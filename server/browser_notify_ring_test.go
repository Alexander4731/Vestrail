package server

import (
	"sync"
	"testing"
	"time"

	"github.com/Alexander4731/Vestrail/notify"
)

func TestBrowserNotifyRingWrapAndSnapshotOwnership(t *testing.T) {
	hub := newBrowserNotifyHub()
	const total = 3*browserNotifyRingSize + 17
	for range total {
		hub.Publish(notify.BrowserEvent{Title: "test-event"})
	}
	latest, items := hub.Since(0)
	if latest != total || len(items) != browserNotifyRingSize {
		t.Fatalf("latest=%d count=%d", latest, len(items))
	}
	for index, item := range items {
		if item.Seq != int64(total-browserNotifyRingSize+index+1) || item.CreatedAt.IsZero() {
			t.Fatalf("item %d out of order or missing timestamp: %+v", index, item)
		}
	}
	items[0].Title = "test-snapshot-mutation"
	_, next := hub.Since(0)
	if next[0].Title != "test-event" {
		t.Fatal("snapshot mutation changed the notification buffer")
	}
	hub.Publish(notify.BrowserEvent{Title: "test-next"})
	latest, next = hub.Since(total - 1)
	if latest != total+1 || len(next) != 2 || next[0].Seq != total || next[1].Seq != total+1 {
		t.Fatalf("incremental wrapped window latest=%d items=%+v", latest, next)
	}
}

func TestBrowserNotifyRingConcurrentPublishAndRead(t *testing.T) {
	hub := newBrowserNotifyHub()
	var group sync.WaitGroup
	for range 4 {
		group.Go(func() {
			for range browserNotifyRingSize {
				hub.Publish(notify.BrowserEvent{Title: "test-concurrent"})
				_, items := hub.Since(0)
				for index := 1; index < len(items); index++ {
					if items[index].Seq != items[index-1].Seq+1 {
						t.Error("concurrent notification snapshot is not contiguous")
						return
					}
				}
			}
		})
	}
	group.Wait()
	latest, items := hub.Since(0)
	if latest != 4*browserNotifyRingSize || len(items) != browserNotifyRingSize {
		t.Fatalf("concurrent latest=%d count=%d", latest, len(items))
	}
}

func BenchmarkBrowserNotifyPublishFullRing(b *testing.B) {
	hub := newBrowserNotifyHub()
	event := notify.BrowserEvent{Title: "test-event", CreatedAt: time.Unix(1, 0)}
	for range browserNotifyRingSize {
		hub.Publish(event)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		hub.Publish(event)
	}
}
