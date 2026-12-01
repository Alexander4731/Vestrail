package notify

import (
	"strings"
	"testing"
)

func TestOperatorRequestBrowserNotificationAndFilter(t *testing.T) {
	var events []BrowserEvent
	ctx := WithBrowserSink(t.Context(), func(event BrowserEvent) { events = append(events, event) })
	count, err := (browserChannel{}).Send(ctx, map[string]any{}, Message{Items: []Item{{Kind: EventOperatorInputRequired, TaskID: 42, RequestID: 7, Name: "需要输入", Summary: "local fixture", Severity: "high"}}})
	if err != nil || count != 1 || len(events) != 1 || events[0].Kind != EventOperatorInputRequired || !strings.Contains(events[0].URL, "id=42&request=7") {
		t.Fatalf("notification=%+v count=%d error=%v", events, count, err)
	}
	snap := Snapshot{Kind: EventOperatorInputRequired, TaskID: 42}
	if !Match(Filter{MinSeverity: "critical", VulnClassInclude: []string{"SQL"}}, snap) {
		t.Fatal("finding-only filters swallowed operator request")
	}
	if Match(Filter{TaskIDs: []int64{43}}, snap) {
		t.Fatal("task filter bypassed")
	}
}
