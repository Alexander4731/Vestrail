package server

import (
	"sync"
	"sync/atomic"

	"github.com/Alexander4731/Vestrail/db"
)

// Broadcaster is a per-task in-process pub/sub for live activity events. The
// engine publishes each appended activity at its single emit point; SSE handlers
// subscribe per task. Storage (activity table) and the live stream come from the
// same Publish call, so they never diverge.
type Broadcaster struct {
	mu   sync.Mutex
	subs map[string]map[chan db.Activity]*atomic.Bool
}

func NewBroadcaster() *Broadcaster {
	return &Broadcaster{subs: map[string]map[chan db.Activity]*atomic.Bool{}}
}

// Subscribe returns a buffered channel of activities for a task plus an
// unsubscribe func the caller must invoke (defer) to release it.
func (b *Broadcaster) Subscribe(task string) (<-chan db.Activity, func()) {
	ch, _, unsubscribe := b.SubscribeWithOverflow(task)
	return ch, unsubscribe
}

func (b *Broadcaster) SubscribeWithOverflow(task string) (<-chan db.Activity, *atomic.Bool, func()) {
	ch := make(chan db.Activity, 256)
	overflow := &atomic.Bool{}
	b.mu.Lock()
	if b.subs[task] == nil {
		b.subs[task] = map[chan db.Activity]*atomic.Bool{}
	}
	b.subs[task][ch] = overflow
	b.mu.Unlock()

	var once sync.Once
	return ch, overflow, func() {
		once.Do(func() {
			b.mu.Lock()
			if m := b.subs[task]; m != nil {
				delete(m, ch)
				if len(m) == 0 {
					delete(b.subs, task)
				}
			}
			b.mu.Unlock()
			close(ch)
		})
	}
}

// Publish fans an activity out to all subscribers of a task. Non-blocking: if a
// subscriber's buffer is full the event is dropped — the client reconnects with
// its last seq cursor and catches up the gap from the DB, so liveness never
// stalls the engine.
func (b *Broadcaster) Publish(task string, a db.Activity) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for ch, overflow := range b.subs[task] {
		select {
		case ch <- a:
		default:
			overflow.Store(true)
		}
	}
}
