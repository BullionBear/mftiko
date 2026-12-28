package agent

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	"github.com/BullionBear/mftiko/exchange"
	"github.com/BullionBear/mftiko/internal/platform/agent"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// Markets is the venue lookup planning needs. MarketsFrom adapts an *exchange.Registry.
type Markets interface {
	Market(venue string) (exchange.Market, bool)
}

// placed is one feed as the last commit left it. The key is the feed, topic.UniversalTicker.
// Channel is the packing key from the adapter: feeds that share it take one budget slot and
// one connection. It is not subscribed here. A feed of a declared source has only Source, Conn and
// Feeds, and its key is placeID.
type placed struct {
	Source  *sessionv1.SourceDecl
	Conn    string
	Venue   string
	Route   string
	Channel string
	Feeds   []string
	Cost    int
	URL     string
}

// snapshot is the placement commit last published. ByHash is filled only from the store at start, so a
// restart sticks a feed back on its conn, and a hash with no owner is forgotten after that.
type snapshot struct {
	Atoms  map[string]placed // feed -> placement
	Linger map[string]time.Time
	ByHash map[string]string // feed hash -> conn, initial load only
}

// outcome is what one demand key became. Reject is an ack reason the agent decided itself.
// Otherwise the feed rides on Worker, and READY or REJECTED comes from that worker's Report.
type outcome struct {
	Reject  string
	Subject string
	Worker  agent.WorkerKey
	Feed    string
	Source  *sessionv1.SourceDecl // nil is the built-in worker
}

// feedIn is one demand key, or a Reject that skips placement.
type feedIn struct {
	Key    string
	Entry  Entry
	Reject string
}

type derived struct {
	Atoms    map[string]placed
	Linger   map[string]time.Time
	Plans    map[agent.WorkerKey]agent.Plan[Spec, Live]
	Outcomes map[string]outcome
}

type owner struct {
	key  string
	feed string
}

type atomGroup struct {
	venue, route, channel string
	cost                  int
	url                   string
	owners                []owner
}

type routeKey struct {
	venue, route string
}

// assign places feeds onto conn workers. prev is the last commit. A feed whose owners just hit
// zero stays on its worker until linger has passed, so the worker does not drop it in the
// meantime. A later commit at the same moment still sees the timer as just started. The agent
// does not resolve symbols or name atoms: the payload is the feed list, and the worker derives
// the subscription.
func assign(inst string, now time.Time, linger time.Duration, markets Markets, overrides map[string]string, feeds []feedIn, prev snapshot) derived {
	if linger < 0 {
		linger = 0
	}
	out := derived{
		Atoms:    map[string]placed{},
		Linger:   map[string]time.Time{},
		Plans:    map[agent.WorkerKey]agent.Plan[Spec, Live]{},
		Outcomes: map[string]outcome{},
	}
	groups := map[string]*atomGroup{}
	var ids []string
	for _, f := range feeds {
		sub := feedSubject(inst, f.Entry.Source, f.Entry.Feed)
		if f.Reject != "" {
			out.Outcomes[f.Key] = outcome{Reject: f.Reject, Subject: sub}
			continue
		}
		if f.Entry.Source != nil {
			continue // assignSources
		}
		id, g, reason := classify(markets, f)
		if reason != "" {
			out.Outcomes[f.Key] = outcome{Reject: reason, Subject: sub}
			continue
		}
		cur := groups[id]
		if cur == nil {
			groups[id] = g
			ids = append(ids, id)
			continue
		}
		cur.owners = append(cur.owners, g.owners...)
	}
	slices.Sort(ids)
	out.assignSources(inst, feeds)

	urls := map[routeKey]string{}
	failed := map[routeKey]bool{}
	var wanted []string
	for _, id := range ids {
		g := groups[id]
		u, ok := endpoint(markets, overrides, urls, failed, g.venue, g.route, storedURL(prev, id))
		if !ok {
			for _, o := range g.owners {
				out.Outcomes[o.key] = outcome{Reject: "endpoint", Subject: feedSubject(inst, nil, o.feed)}
			}
			delete(groups, id)
			continue
		}
		g.url = u
		wanted = append(wanted, id)
	}

	var lingerIDs []string
	for id := range prev.Atoms {
		if _, ok := groups[id]; ok {
			continue
		}
		if _, ok := out.Atoms[id]; ok {
			continue
		}
		lingerIDs = append(lingerIDs, id)
	}
	slices.Sort(lingerIDs)
	for _, id := range lingerIDs {
		a := prev.Atoms[id]
		if _, _, _, ok := parseConn(a.Conn); !ok && a.Source == nil {
			continue
		}
		since, waiting := prev.Linger[id]
		if waiting && now.Sub(since) >= linger {
			continue
		}
		if !waiting {
			since = now
		}
		if a.Source == nil {
			u, ok := endpoint(markets, overrides, urls, failed, a.Venue, a.Route, a.URL)
			if !ok {
				continue
			}
			a.URL = u
		}
		a.Feeds = slices.Clone(a.Feeds)
		out.Atoms[id] = a
		out.Linger[id] = since
	}

	used := map[routeKey]map[uint32]int{}
	// charged is one slot per channel on a connection. A second feed of that channel is free.
	charged := map[string]bool{}
	add := func(venue, route, channel, conn string, n uint32, cost int) {
		if channel != "" {
			k := conn + "\n" + channel
			if charged[k] {
				return
			}
			charged[k] = true
		}
		rk := routeKey{venue, route}
		m := used[rk]
		if m == nil {
			m = map[uint32]int{}
			used[rk] = m
		}
		m[n] += cost
	}
	for id, a := range out.Atoms {
		v, r, n, ok := parseConn(a.Conn)
		if !ok {
			continue
		}
		ch := a.Channel
		if ch == "" {
			ch = id
		}
		add(v, r, ch, a.Conn, n, a.Cost)
	}

	type pack struct {
		venue, route, channel string
	}
	clusters := map[pack][]string{}
	var packs []pack
	for _, id := range wanted {
		g := groups[id]
		p := pack{g.venue, g.route, g.channel}
		if _, ok := clusters[p]; !ok {
			packs = append(packs, p)
		}
		clusters[p] = append(clusters[p], id)
	}
	slices.SortFunc(packs, func(a, b pack) int {
		if c := strings.Compare(a.venue, b.venue); c != 0 {
			return c
		}
		if c := strings.Compare(a.route, b.route); c != 0 {
			return c
		}
		return strings.Compare(a.channel, b.channel)
	})
	for _, p := range packs {
		ids := clusters[p]
		slices.Sort(ids)
		g0 := groups[ids[0]]
		conn, sticky := clusterConn(prev, ids, groups)
		if !sticky {
			budget := 0
			if m, ok := marketOf(markets, g0.venue); ok {
				budget = m.Budget(g0.route)
			}
			n, ok := lowest(used[routeKey{g0.venue, g0.route}], g0.cost, budget)
			if !ok {
				for _, id := range ids {
					for _, o := range groups[id].owners {
						out.Outcomes[o.key] = outcome{Reject: "connection budget", Subject: feedSubject(inst, nil, o.feed)}
					}
				}
				continue
			}
			conn = workerKey(g0.venue, g0.route, n)
		}
		v, r, n, ok := parseConn(conn)
		if !ok {
			continue
		}
		add(v, r, p.channel, conn, n, g0.cost)
		for _, id := range ids {
			out.Atoms[id] = groups[id].placed(conn)
		}
	}

	for _, id := range wanted {
		a, ok := out.Atoms[id]
		if !ok {
			continue
		}
		wk := agent.WorkerKey(a.Conn)
		for _, o := range groups[id].owners {
			out.Outcomes[o.key] = outcome{Subject: feedSubject(inst, nil, o.feed), Worker: wk, Feed: o.feed}
		}
	}

	byConn := map[string][]string{}
	var conns []string
	for id, a := range out.Atoms {
		if _, ok := byConn[a.Conn]; !ok {
			conns = append(conns, a.Conn)
		}
		byConn[a.Conn] = append(byConn[a.Conn], id)
	}
	slices.Sort(conns)
	for _, conn := range conns {
		atomIDs := byConn[conn]
		slices.Sort(atomIDs)
		if src := out.Atoms[atomIDs[0]].Source; src != nil {
			var names []string
			for _, id := range atomIDs {
				names = append(names, out.Atoms[id].Feeds...)
			}
			out.Plans[agent.WorkerKey(conn)] = agent.Plan[Spec, Live]{Spawn: Spec{Source: src}, Live: Live{Feeds: names}, Start: true}
			continue
		}
		v, r, n, ok := parseConn(conn)
		if !ok {
			continue
		}
		live := Live{Feeds: atomIDs}
		out.Plans[agent.WorkerKey(conn)] = agent.Plan[Spec, Live]{
			Spawn: Spec{Venue: v, Route: r, N: n, URL: out.Atoms[atomIDs[0]].URL},
			Live:  live,
			Start: true,
		}
	}
	return out
}

func classify(markets Markets, f feedIn) (string, *atomGroup, string) {
	if exchange.RetiredTopic(string(f.Entry.Topic)) {
		return "", nil, "invalid"
	}
	t := f.Entry.Ticker
	if t.Venue == "" || f.Entry.Feed == "" {
		return "", nil, "unknown venue"
	}
	m, ok := marketOf(markets, t.Venue)
	if !ok {
		return "", nil, "unknown venue"
	}
	ref, err := m.Atom(f.Entry.Topic, routeInfo(t))
	if err != nil {
		if errors.Is(err, exchange.ErrUnsupported) {
			return "", nil, "unsupported"
		}
		return "", nil, err.Error()
	}
	if ref.Route == "" || ref.Channel == "" {
		return "", nil, "unsupported"
	}
	cost := m.Cost(ref.Channel)
	if cost <= 0 {
		cost = 1
	}
	g := &atomGroup{
		venue: t.Venue, route: ref.Route, channel: ref.Channel, cost: cost,
		owners: []owner{{key: f.Key, feed: f.Entry.Feed}},
	}
	return f.Entry.Feed, g, ""
}

// routeInfo is enough for an adapter to name the route. The channel it returns is only a packing
// hint. The conn worker subscribes with the instrument from its own venue table.
func routeInfo(t symbol.UniversalTicker) *symbol.Info {
	info := &symbol.Info{Ticker: t, ExchTicker: t.Symbol, Status: symbol.Tradable}
	if t.Category != symbol.Spot {
		info.ContractSize = 1
	}
	return info
}

func marketOf(markets Markets, venue string) (exchange.Market, bool) {
	if markets == nil {
		return nil, false
	}
	m, ok := markets.Market(venue)
	if !ok || m == nil {
		return nil, false
	}
	return m, true
}

func (g *atomGroup) placed(conn string) placed {
	seen := map[string]bool{}
	var feeds []string
	for _, o := range g.owners {
		if o.feed == "" || seen[o.feed] {
			continue
		}
		seen[o.feed] = true
		feeds = append(feeds, o.feed)
	}
	slices.Sort(feeds)
	return placed{Conn: conn, Venue: g.venue, Route: g.route, Channel: g.channel, Feeds: feeds, Cost: g.cost, URL: g.url}
}

// clusterConn is the connection a set of feeds already shares. Feeds of one channel stay
// together: the lowest n among them, or a feed of that channel still lingering there.
// sticky is false when none of them has a place yet.
func clusterConn(prev snapshot, ids []string, groups map[string]*atomGroup) (string, bool) {
	if len(ids) == 0 {
		return "", false
	}
	g0 := groups[ids[0]]
	best := ""
	var bestN uint32
	found := false
	consider := func(conn string) {
		_, _, n, ok := parseConn(conn)
		if !ok || !connMatches(conn, g0.venue, g0.route) {
			return
		}
		if found && n >= bestN {
			return
		}
		found = true
		bestN = n
		best = conn
	}
	for _, id := range ids {
		consider(stickyConn(prev, id, g0.venue, g0.route))
	}
	for _, a := range prev.Atoms {
		if a.Channel == "" || a.Channel != g0.channel || a.Venue != g0.venue || a.Route != g0.route {
			continue
		}
		consider(a.Conn)
	}
	return best, found
}

func storedURL(prev snapshot, id string) string {
	if prev.Atoms == nil {
		return ""
	}
	return prev.Atoms[id].URL
}

func stickyConn(prev snapshot, id, venue, route string) string {
	if prev.Atoms != nil {
		if a, ok := prev.Atoms[id]; ok && connMatches(a.Conn, venue, route) {
			return a.Conn
		}
	}
	if prev.ByHash == nil {
		return ""
	}
	c := prev.ByHash[state.WorkerHash(id)]
	if connMatches(c, venue, route) {
		return c
	}
	return ""
}

func connMatches(conn, venue, route string) bool {
	v, r, _, ok := parseConn(conn)
	return ok && v == venue && r == route
}

// endpoint returns the websocket URL for a route. A failure keeps a URL already stored for the
// atom; with none, the feeds are rejected and the rest of the commit still runs.
func endpoint(markets Markets, overrides map[string]string, cache map[routeKey]string, failed map[routeKey]bool, venue, route, stored string) (string, bool) {
	k := routeKey{venue, route}
	if u, ok := cache[k]; ok {
		return u, true
	}
	if failed[k] {
		if stored != "" {
			return stored, true
		}
		return "", false
	}
	m, ok := marketOf(markets, venue)
	if !ok {
		if stored != "" {
			return stored, true
		}
		failed[k] = true
		return "", false
	}
	override := ""
	if overrides != nil {
		override = overrides[venue]
	}
	u, err := m.Endpoint(route, override)
	if err != nil || u == "" {
		if stored != "" {
			cache[k] = stored
			return stored, true
		}
		failed[k] = true
		return "", false
	}
	cache[k] = u
	return u, true
}

// lowest is the smallest n on a route with room for cost. budget <= 0 means no limit, so every
// new atom shares n = 0. A cost above a positive budget fits nowhere.
func lowest(used map[uint32]int, cost, budget int) (uint32, bool) {
	if budget > 0 && cost > budget {
		return 0, false
	}
	var maxN uint32
	have := false
	for n := range used {
		if !have || n > maxN {
			maxN = n
			have = true
		}
	}
	var n uint32
	for {
		u := 0
		if used != nil {
			u = used[n]
		}
		if budget <= 0 || u+cost <= budget {
			return n, true
		}
		if n == math.MaxUint32 {
			return 0, false
		}
		if !have || n >= maxN {
			return n + 1, true
		}
		n++
	}
}

func workerKey(venue, route string, n uint32) string {
	return fmt.Sprintf("md/%s/%s/%d", venue, route, n)
}

func parseConn(key string) (venue, route string, n uint32, ok bool) {
	rest, ok := strings.CutPrefix(key, "md/")
	if !ok {
		return "", "", 0, false
	}
	venue, rest, ok = strings.Cut(rest, "/")
	if !ok || venue == "" {
		return "", "", 0, false
	}
	route, ns, ok := strings.Cut(rest, "/")
	if !ok || route == "" || strings.Contains(ns, "/") {
		return "", "", 0, false
	}
	u, err := strconv.ParseUint(ns, 10, 32)
	if err != nil {
		return "", "", 0, false
	}
	return venue, route, uint32(u), true
}
