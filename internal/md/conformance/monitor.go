package conformance

import (
	"bytes"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	mdv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/md/v1"
	"github.com/BullionBear/mftiko/contract/wire/envelope"
)

const (
	// reportGrace is how much later than an event the Report of its conn_epoch may be read: they come over two
	// connections, so the order they were written in is not the order they are read in.
	reportGrace = 250 * time.Millisecond
	// clockSlack is how far md_ts_ns may be from the time the message is read.
	clockSlack = 5 * time.Second
)

// message is one feed event as it was published.
type message struct {
	epoch, seq uint64
	mdTs       int64
	at         time.Time
	payload    []byte
	ev         *mdv1.FeedEvent
}

func (m *message) after(epoch, seq uint64) bool {
	return m.epoch > epoch || m.epoch == epoch && m.seq > seq
}

// feedLog is everything one feed published. The three errors are the first thing wrong of each kind.
type feedLog struct {
	msgs                  []*message
	envelopeErr, eventErr string
}

// monitor subscribes to a source's subjects before the worker starts and checks every message as it comes.
type monitor struct {
	prefix  string                    // subject root with the trailing dot
	epochs  func() uint64             // the highest conn_epoch reported
	uidOK   func(string, uint32) bool // whether uid is, or just was, the ticker's
	mu      sync.Mutex
	feeds   map[string]*feedLog
	strange string // a message on a subject that is no feed
	wake    chan struct{}
}

func newMonitor(prefix string, epochs func() uint64, uidOK func(string, uint32) bool) *monitor {
	return &monitor{prefix: prefix, epochs: epochs, uidOK: uidOK, feeds: map[string]*feedLog{}, wake: make(chan struct{})}
}

func (m *monitor) receive(msg *nats.Msg) {
	now := time.Now()
	feed := strings.TrimPrefix(msg.Subject, m.prefix)
	topic, ticker, ok := strings.Cut(feed, ".")
	rec, envErr, evErr := inspect(msg.Data, now, topic)
	if envErr == "" {
		for wait := now.Add(reportGrace); m.epochs() < rec.epoch; time.Sleep(time.Millisecond) {
			if time.Now().After(wait) {
				envErr = fmt.Sprintf("conn_epoch %d was used, but the last Report has %d", rec.epoch, m.epochs())
				break
			}
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !ok || strings.Contains(ticker, ".") {
		m.strange = msg.Subject
		return
	}
	l := m.feeds[feed]
	if l == nil {
		l = &feedLog{}
		m.feeds[feed] = l
	}
	if envErr == "" {
		if envErr = order(l, rec); envErr == "" && !m.uidOK(ticker, rec.ev.GetUid()) && evErr == "" {
			evErr = fmt.Sprintf("uid %d is not SYM's for %s", rec.ev.GetUid(), ticker)
		}
		l.msgs = append(l.msgs, rec)
	}
	if l.envelopeErr == "" && envErr != "" {
		l.envelopeErr = feed + ": " + envErr
	}
	if l.eventErr == "" && evErr != "" {
		l.eventErr = fmt.Sprintf("%s: %s (conn_epoch %d, seq %d)", feed, evErr, rec.epoch, rec.seq)
	}
	close(m.wake)
	m.wake = make(chan struct{})
}

// order checks seq against the message before it: contiguous within a conn_epoch, from 1 in a new one.
func order(l *feedLog, rec *message) string {
	if len(l.msgs) == 0 {
		if rec.seq != 1 {
			return fmt.Sprintf("the first message has seq %d, want 1", rec.seq)
		}
		return ""
	}
	last := l.msgs[len(l.msgs)-1]
	switch {
	case rec.epoch < last.epoch:
		return fmt.Sprintf("conn_epoch went back from %d to %d", last.epoch, rec.epoch)
	case rec.epoch > last.epoch && rec.seq != 1:
		return fmt.Sprintf("conn_epoch %d starts at seq %d, want 1", rec.epoch, rec.seq)
	case rec.epoch == last.epoch && rec.seq != last.seq+1:
		return fmt.Sprintf("seq %d after %d in conn_epoch %d", rec.seq, last.seq, rec.epoch)
	}
	return ""
}

func inspect(b []byte, now time.Time, topic string) (rec *message, envErr, evErr string) {
	ts, epoch, seq, _, payload, err := envelope.Parse(b)
	if err != nil {
		return nil, err.Error(), ""
	}
	rec = &message{epoch: epoch, seq: seq, mdTs: ts, at: now, payload: payload, ev: &mdv1.FeedEvent{}}
	switch d := now.Sub(time.Unix(0, ts)); {
	case !bytes.Equal(b, envelope.Append(nil, ts, epoch, seq, payload)):
		return rec, "digest is not the xxHash64 of the payload", ""
	case epoch == 0 || seq == 0:
		return rec, fmt.Sprintf("conn_epoch %d, seq %d: both start at 1", epoch, seq), ""
	case d > clockSlack || d < -clockSlack:
		return rec, fmt.Sprintf("md_ts_ns is %s from the time it was published", d.Round(time.Millisecond)), ""
	}
	if err := proto.Unmarshal(payload, rec.ev); err != nil {
		return rec, "", "the payload is not a FeedEvent"
	}
	if want, got := kindOf(topic), eventKind(rec.ev); got != want {
		return rec, "", fmt.Sprintf("the event is %q, a %s feed carries %q", got, topic, want)
	}
	return rec, "", numbers(rec.ev.ProtoReflect())
}

// kindOf is the FeedEvent field of a topic (PROTOCOL §7.1).
func kindOf(topic string) string {
	switch topic {
	case "bestquote":
		return "best_quote"
	case "aggtrade":
		return "agg_trade"
	case "orderbook_delta":
		return "order_book_delta"
	}
	if strings.HasPrefix(topic, "kline_") {
		return "kline"
	}
	return topic
}

func eventKind(ev *mdv1.FeedEvent) string {
	m := ev.ProtoReflect()
	if f := m.WhichOneof(m.Descriptor().Oneofs().ByName("event")); f != nil {
		return string(f.Name())
	}
	return ""
}

// numbers finds a NaN or an infinity: a value the venue did not send is left unset (E04-D014).
func numbers(m protoreflect.Message) (bad string) {
	m.Range(func(f protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case f.Kind() == protoreflect.DoubleKind && !f.IsList():
			if x := v.Float(); math.IsNaN(x) || math.IsInf(x, 0) {
				bad = string(f.Name()) + " is not a number; leave an absent value unset"
			}
		case f.Kind() == protoreflect.MessageKind && f.IsList():
			for i := 0; i < v.List().Len() && bad == ""; i++ {
				bad = numbers(v.List().Get(i).Message())
			}
		case f.Kind() == protoreflect.MessageKind:
			bad = numbers(v.Message())
		}
		return bad == ""
	})
	return bad
}

// log is a copy of one feed's record.
func (m *monitor) log(feed string) feedLog {
	m.mu.Lock()
	defer m.mu.Unlock()
	l := m.feeds[feed]
	if l == nil {
		return feedLog{}
	}
	return feedLog{msgs: l.msgs[:len(l.msgs):len(l.msgs)], envelopeErr: l.envelopeErr, eventErr: l.eventErr}
}

// first is the first error of one kind over every feed, or a message on a subject that is none.
func (m *monitor) first(pick func(*feedLog) string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.strange != "" {
		return "published on " + m.strange + ", which is not {feed_prefix}.{topic}.{ticker}"
	}
	for _, l := range m.feeds {
		if e := pick(l); e != "" {
			return e
		}
	}
	return ""
}

// wait waits up to d until ok says yes.
func (m *monitor) wait(d time.Duration, ok func() bool) bool {
	deadline := time.Now().Add(d)
	for {
		m.mu.Lock()
		wake := m.wake
		m.mu.Unlock()
		if ok() {
			return true
		}
		left := time.Until(deadline)
		if left <= 0 {
			return false
		}
		select {
		case <-wake:
		case <-time.After(min(left, 20*time.Millisecond)):
		}
	}
}
