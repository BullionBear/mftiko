package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// sseQueueCapDefault is the per-connection send buffer (E10-D095). The decision
// says the buffer has a limit and does not pick the number, same as the audit
// queue (E10-D049). Tests set sseQueueCap before the handler starts.
const sseQueueCapDefault = 256

var sseQueueCap = sseQueueCapDefault

const sseHeartbeatDefault = 15 * time.Second

var sseHeartbeat = sseHeartbeatDefault

var (
	// sseSendWait is how long a full send buffer may stay full before the connection is dropped (E10-D095). The state
	// of every session goes out at once when a client connects, and can be more than the buffer holds.
	sseSendWait = 10 * time.Second
	// ssePoll is how often a stream looks whether the store went away. The mirror signals changes, not silence.
	ssePoll = time.Second
	// sseCatchUp bounds the wait for a mirror that is behind the revision a client resumes from, which it saw at
	// another replica. A store that was replaced may never get there.
	sseCatchUp = 2 * time.Second
)

func (s *Server) StreamEvents(w http.ResponseWriter, r *http.Request, params apiv1.StreamEventsParams) {
	if len(params.Topics) == 0 {
		writeProblem(w, http.StatusBadRequest, apiv1.ErrorCodeValidationFailed, http.StatusText(http.StatusBadRequest), "missing parameter", []apiv1.FieldError{{
			Path:   "topics",
			Reason: "required",
		}})
		return
	}
	topics := map[apiv1.EventTopic]bool{}
	var topicList []apiv1.EventTopic
	for _, topic := range params.Topics {
		if topic != apiv1.Sessions && topic != apiv1.Instances {
			continue
		}
		if topics[topic] {
			continue
		}
		topics[topic] = true
		topicList = append(topicList, topic)
	}
	if len(topics) == 0 {
		writeProblem(w, http.StatusBadRequest, apiv1.ErrorCodeValidationFailed, http.StatusText(http.StatusBadRequest), "invalid request", []apiv1.FieldError{{
			Path: "topics", Reason: "is not a topic",
		}})
		return
	}
	sessionID := ""
	if params.SessionId != nil {
		sessionID = *params.SessionId
	}
	qcap := sseQueueCap
	if qcap < 1 {
		qcap = 1
	}
	hb := sseHeartbeat
	if hb <= 0 {
		hb = sseHeartbeatDefault
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	hub := newSSEHub(w, qcap, cancel)
	// net/http finishes the response on this goroutine when StreamEvents
	// returns. writeLoop has to be done first, or its Flush races with that.
	done := make(chan struct{})
	go func() {
		defer close(done)
		hub.writeLoop(ctx, hb)
	}()
	defer func() {
		cancel()
		if hub.rc != nil {
			_ = hub.rc.SetWriteDeadline(time.Now())
		}
		<-done
	}()

	conn := &sseConn{s: s, hub: hub, topics: topics, topicList: topicList, sessionID: sessionID, sent: map[string][]byte{}}
	resume := ""
	if params.LastEventID != nil {
		resume = *params.LastEventID
	}
	conn.run(ctx, resume)
}

type sseMsg struct {
	id    string
	event string
	data  []byte
}

type sseHub struct {
	w      io.Writer
	rc     *http.ResponseController
	ch     chan sseMsg
	cancel context.CancelFunc
	once   sync.Once
}

func newSSEHub(w http.ResponseWriter, cap int, cancel context.CancelFunc) *sseHub {
	return &sseHub{
		w: w, rc: http.NewResponseController(w), ch: make(chan sseMsg, cap), cancel: cancel,
	}
}

func (h *sseHub) send(m sseMsg) bool {
	select {
	case h.ch <- m:
		return true
	default:
		h.fail()
		return false
	}
}

// sendWait is send for a caller that can wait: it drops the connection only when the buffer stays full for sseSendWait.
func (h *sseHub) sendWait(ctx context.Context, m sseMsg) bool {
	select {
	case h.ch <- m:
		return true
	default:
	}
	t := time.NewTimer(sseSendWait)
	defer t.Stop()
	select {
	case h.ch <- m:
		return true
	case <-ctx.Done():
		return false
	case <-t.C:
		h.fail()
		return false
	}
}

func (h *sseHub) fail() {
	h.once.Do(func() {
		if h.rc != nil {
			_ = h.rc.SetWriteDeadline(time.Now())
		}
		if h.cancel != nil {
			h.cancel()
		}
	})
}

func (h *sseHub) writeLoop(ctx context.Context, hb time.Duration) {
	defer h.cancel()
	ticker := time.NewTicker(hb)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			// Events already queued were accepted before cancellation. Write them
			// before returning so the last log frame, including end, is not dropped.
			h.drain()
			return
		case msg, ok := <-h.ch:
			if !ok {
				return
			}
			if err := writeSSE(h.w, msg); err != nil {
				h.fail()
				return
			}
			flushSSE(h.w)
			ticker.Reset(hb)
		case <-ticker.C:
			if _, err := io.WriteString(h.w, ": keepalive\n\n"); err != nil {
				h.fail()
				return
			}
			flushSSE(h.w)
		}
	}
}

// drain writes events queued before cancellation. It does not wait for new ones.
func (h *sseHub) drain() {
	for {
		select {
		case msg, ok := <-h.ch:
			if !ok {
				return
			}
			if err := writeSSE(h.w, msg); err != nil {
				return
			}
			flushSSE(h.w)
		default:
			return
		}
	}
}

func writeSSE(w io.Writer, m sseMsg) error {
	var b bytes.Buffer
	if m.id != "" {
		fmt.Fprintf(&b, "id: %s\n", m.id)
	}
	fmt.Fprintf(&b, "event: %s\n", m.event)
	for _, line := range strings.Split(string(m.data), "\n") {
		fmt.Fprintf(&b, "data: %s\n", line)
	}
	b.WriteByte('\n')
	_, err := w.Write(b.Bytes())
	return err
}

func flushSSE(w io.Writer) {
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
}

// sseConn is one client of /events. It sends what the mirror holds each time that changes: an event is the whole state
// of one resource, so changes that arrive while the client is being served are one event (E25-D010).
type sseConn struct {
	s         *Server
	hub       *sseHub
	topics    map[apiv1.EventTopic]bool
	topicList []apiv1.EventTopic
	sessionID string

	sent map[string][]byte // the last body sent, by resource
	recs map[string]*sessionRecord
}

// run serves the stream until ctx ends or the client is dropped. resume is the Last-Event-ID, or "".
//
// The id is the revision of the state that was sent. A client that comes back with one gets the current state, as any
// client does, and session_removed for the sessions deleted since: nothing else can be told from the state alone. An id
// this API cannot resume from gets reset first, whether the store has forgotten that revision or the id is of another
// form: a browser that stays open over an upgrade sends one, and gives up for good on an error status.
func (c *sseConn) run(ctx context.Context, resume string) {
	if resume != "" && !c.resume(ctx, resume) {
		return
	}
	tick := time.NewTicker(ssePoll)
	defer tick.Stop()
	var shown reading
	for first := true; ; first = false {
		changed := c.s.changed() // before the read: a change after the read is seen
		rd := c.s.read()
		if !rd.ok {
			// What was sent last stands. It is sent again, marked as not fresh.
			rd.view = shown.view
		}
		if first || rd.ok != shown.ok || rd.view.Rev != shown.view.Rev {
			if !c.emit(ctx, c.build(ctx, rd), rd) {
				return
			}
			shown = rd
		}
		select {
		case <-ctx.Done():
			return
		case <-changed:
		case <-tick.C:
		}
	}
}

// resume tells the client what the current state does not: the sessions deleted since the revision in id.
func (c *sseConn) resume(ctx context.Context, id string) bool {
	rev, err := strconv.ParseInt(id, 10, 64)
	if err != nil || rev < 1 {
		return c.reset(ctx)
	}
	if m := c.s.mirror.Load(); m != nil {
		wctx, cancel := context.WithTimeout(ctx, sseCatchUp)
		_ = m.WaitRev(wctx, rev)
		cancel()
	}
	gone, err := c.s.sessionsDeletedSince(ctx, rev)
	if ctx.Err() != nil {
		return false
	}
	if err != nil {
		return c.reset(ctx)
	}
	if !c.topics[apiv1.Sessions] {
		return true
	}
	for _, sid := range gone {
		if c.sessionID != "" && sid != c.sessionID {
			continue
		}
		if !c.removed(ctx, sid) {
			return false
		}
	}
	return true
}

func (c *sseConn) reset(ctx context.Context) bool {
	return c.send(ctx, "", "reset", apiv1.ResetEvent{Topics: c.topicList})
}

func (c *sseConn) removed(ctx context.Context, sid string) bool {
	return c.send(ctx, "", "session_removed", apiv1.SessionRemovedEvent{SessionId: sid})
}

func (c *sseConn) send(ctx context.Context, id, event string, body any) bool {
	data, err := json.Marshal(body)
	if err != nil {
		return false
	}
	return c.hub.sendWait(ctx, sseMsg{id: id, event: event, data: data})
}

type sseItem struct {
	key, event string
	body       []byte
}

// build is every resource the client asked for, sessions first, each in the order of its name.
func (c *sseConn) build(ctx context.Context, rd reading) []sseItem {
	fresh := c.s.freshness(rd)
	var items []sseItem
	if c.topics[apiv1.Sessions] {
		for key, e := range rd.view.Entries {
			plane, inst, err := state.Owner(key)
			if err != nil || plane != state.PlaneSTS {
				continue
			}
			id := sessionIDOfSpec(key, inst)
			if id == "" || (c.sessionID != "" && id != c.sessionID) {
				continue
			}
			spec := append([]byte(nil), e.Value...)
			rec := c.recordFor(ctx, id, e.CreateRevision, spec)
			sess, err := c.s.sessionIn(rd, inst, id, spec, e.ModRevision, rec)
			if err != nil {
				continue
			}
			body, err := json.Marshal(detailFrom(sess, fresh))
			if err != nil {
				continue
			}
			items = append(items, sseItem{key: "session/" + id, event: "session", body: body})
		}
		slices.SortFunc(items, func(a, b sseItem) int { return strings.Compare(a.key, b.key) })
	}
	if c.topics[apiv1.Instances] {
		for _, name := range slices.Sorted(maps.Keys(c.s.cfg.Planes)) {
			detail, ok := c.s.instanceDetail(rd, name, c.s.cfg.Planes[name], fresh)
			if !ok {
				continue
			}
			body, err := json.Marshal(detail)
			if err != nil {
				continue
			}
			items = append(items, sseItem{key: "instance/" + name, event: "instance", body: body})
		}
	}
	return items
}

func (c *sseConn) recordFor(ctx context.Context, id string, createRev int64, spec []byte) *sessionRecord {
	key := id + "\x00" + strconv.FormatInt(createRev, 10)
	if rec, ok := c.recs[key]; ok {
		return rec
	}
	rec, err := c.s.rowForView(ctx, id, createRev, spec)
	if err != nil || rec == nil {
		return nil
	}
	if c.recs == nil {
		c.recs = map[string]*sessionRecord{}
	}
	c.recs[key] = rec
	return rec
}

// emit sends what differs from what this client has. The last event carries the id: a client that got only some of them
// resumes from before.
func (c *sseConn) emit(ctx context.Context, items []sseItem, rd reading) bool {
	want := make(map[string]struct{}, len(items))
	for _, it := range items {
		want[it.key] = struct{}{}
	}
	var msgs []sseMsg
	for _, key := range slices.Sorted(maps.Keys(c.sent)) {
		if _, ok := want[key]; ok {
			continue
		}
		delete(c.sent, key)
		if id, ok := strings.CutPrefix(key, "session/"); ok {
			body, err := json.Marshal(apiv1.SessionRemovedEvent{SessionId: id})
			if err != nil {
				return false
			}
			msgs = append(msgs, sseMsg{event: "session_removed", data: body})
		}
	}
	for _, it := range items {
		if bytes.Equal(c.sent[it.key], it.body) {
			continue
		}
		c.sent[it.key] = it.body
		msgs = append(msgs, sseMsg{event: it.event, data: it.body})
	}
	if len(msgs) > 0 && rd.view.Rev > 0 {
		msgs[len(msgs)-1].id = strconv.FormatInt(rd.view.Rev, 10)
	}
	for _, m := range msgs {
		if !c.hub.sendWait(ctx, m) {
			return false
		}
	}
	return true
}
