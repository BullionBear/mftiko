package md

import (
	"context"
	"sync"
)

// Bus is the NATS connectivity an MD worker reports. Set is non-blocking and
// may run on the NATS client's callback goroutine. Get is the latest value.
type Bus struct {
	mu     sync.Mutex
	up     bool
	known  bool
	signal chan struct{}
}

// NewBus starts known, with the value from a successful connect (true) or whatever
// the caller last observed. A zero Bus is not usable; Set on it does nothing.
func NewBus(up bool) *Bus {
	return &Bus{up: up, known: true, signal: make(chan struct{}, 1)}
}

// Set records up and wakes the sampler when the value changes. An unchanged
// value does not wake. The wake is one buffered slot, so a burst collapses to
// the latest value and Set returns immediately.
func (b *Bus) Set(up bool) {
	if b == nil || b.signal == nil {
		return
	}
	b.mu.Lock()
	same := b.known && b.up == up
	b.up = up
	b.known = true
	b.mu.Unlock()
	if same {
		return
	}
	select {
	case b.signal <- struct{}{}:
	default:
	}
}

// Get is the latest value. known is false until NewBus or Set.
func (b *Bus) Get() (up, known bool) {
	if b == nil {
		return false, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.up, b.known
}

// BindBus registers disconnect and reconnect callbacks that only call Set.
// onDisconnect and onReconnect are natsx.Conn's methods. Reconnect reports up
// immediately (E12-D065): it does not wait for the reconnect buffer and does
// not change the client's ReconnectBufSize. A nil argument does nothing.
func BindBus(bus *Bus, onDisconnect, onReconnect func(func())) {
	if bus == nil || onDisconnect == nil || onReconnect == nil {
		return
	}
	onDisconnect(func() { bus.Set(false) })
	onReconnect(func() { bus.Set(true) })
}

// WatchBus sends a Report whenever NATS connectivity changes, until ctx ends. It also sends the value already known
// at the start, which is up after a successful connect. It returns at once without a Bus.
func (p *Publisher) WatchBus(ctx context.Context) {
	if p.bus == nil {
		return
	}
	p.noteBus()
	for {
		select {
		case <-ctx.Done():
			return
		case <-p.bus.signal:
			p.noteBus()
		}
	}
}

// noteBus copies the latest sample onto the next Report.
func (p *Publisher) noteBus() {
	up, known := p.bus.Get()
	if !known {
		return
	}
	p.mu.Lock()
	changed := !p.busSet || p.busUp != up
	if changed {
		p.busSet, p.busUp, p.dirty = true, up, true
	}
	p.mu.Unlock()
	if changed {
		p.Flush()
	}
}
