package daemon

import (
	"time"

	"google.golang.org/protobuf/proto"

	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/controller"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// apply derives N1, fills bindings and ends sessions (N2, N3), then deletes
// what N4 and N5 remove. full is the election round or a resync tick (E13-D010).
// It returns the earliest deps deadline still ahead, or the zero time when
// none is (E13-D031). Puts are posted before deletes, and the queue runs them in
// that order: Derive and Gate skip a session whose status is already terminal,
// and Lifecycle does not remove a session that is still running, so one round
// does not put a key it deletes. The round does not wait for its writes
// (E13-D037). v is fresh.
func (c *Controller) apply(v controller.View, full bool) time.Time {
	now := c.intake.now()
	plan := controller.Derive(v, c.intake.planes, now)
	// A round can run again before the mirror lists the assignment just
	// written. Copy the issued_at_ns this term already chose, so the retry
	// does not start deps_timeout over (E13-D002). Gate then reads that value.
	c.keepIssued(v, plan.Writes)
	c.intake.noteDrifts(plan.Drifts)
	gated, next := controller.Gate(v, plan, now)
	c.putAll(v, gated.Writes)
	c.deleteAll(v, controller.Lifecycle(v, full))
	return next
}

func (c *Controller) keepIssued(v controller.View, writes []controller.Write) {
	for _, w := range writes {
		d, ok := w.Value.(*statev1.SessionDemand)
		if !ok {
			continue
		}
		if storedIssued(v, w.Key) == 0 {
			if prev := c.intake.issued[w.Key]; prev != 0 {
				d.IssuedAtNs = prev
			}
		}
		if d.GetIssuedAtNs() != 0 {
			c.intake.issued[w.Key] = d.GetIssuedAtNs()
		}
	}
}

// keepUpdated copies updated_at_ns from the SessionDemand this term last
// posted for the key when the two differ in nothing else. A round that runs
// before the mirror lists that write derives it again with a new clock; with
// the old value the bytes match and the queue drops the repeat (E13-D008, E13-D023,
// E13-D037).
func (c *Controller) keepUpdated(w controller.Write) {
	d, ok := w.Value.(*statev1.SessionDemand)
	if !ok {
		return
	}
	if last := c.intake.posted[w.Key]; last != nil && sameButUpdated(d, last) {
		d.UpdatedAtNs = last.GetUpdatedAtNs()
	}
	c.intake.posted[w.Key] = proto.Clone(d).(*statev1.SessionDemand)
}

func sameButUpdated(a, b *statev1.SessionDemand) bool {
	a = proto.Clone(a).(*statev1.SessionDemand)
	b = proto.Clone(b).(*statev1.SessionDemand)
	a.UpdatedAtNs, b.UpdatedAtNs = 0, 0
	return proto.Equal(a, b)
}

func storedIssued(v controller.View, key string) int64 {
	for _, sess := range v.Sessions {
		if state.SessionDemandKey(sess.Instance, sess.ID) != key || sess.Demand == nil {
			continue
		}
		return sess.Demand.GetIssuedAtNs()
	}
	return 0
}

// putAll posts the round's puts. The queue logs a failed one.
func (c *Controller) putAll(v controller.View, writes []controller.Write) {
	for _, w := range writes {
		c.keepUpdated(w)
		c.writes.post(c.ctx, w.Key, controller.Encode(w.Value), false, v.Rev)
	}
}

// deleteAll posts removals the same way (E13-D035).
func (c *Controller) deleteAll(v controller.View, keys []controller.Delete) {
	for _, d := range keys {
		c.writes.post(c.ctx, d.Key, "", true, v.Rev)
	}
}
