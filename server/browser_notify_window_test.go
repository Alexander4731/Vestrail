package server

import (
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/Alexander4731/Vestrail/notify"
)

func TestBrowserNotifyWindow(t *testing.T) {
	s := &Server{}
	poll := func(query string, oldest, latest int64, count int) {
		t.Helper()
		w := httptest.NewRecorder()
		s.notifyBrowserEvents(w, httptest.NewRequest("GET", "/api/notify/browser/events"+query, nil))
		var result struct {
			Boot   string                `json:"boot_id"`
			Oldest int64                 `json:"oldest_seq"`
			Latest int64                 `json:"latest_seq"`
			Items  []notify.BrowserEvent `json:"items"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		if w.Code != 200 || result.Boot == "" || result.Boot != logSink.bootID || result.Oldest != oldest || result.Latest != latest || len(result.Items) != count || result.Items == nil {
			t.Fatalf("status=%d oldest=%d latest=%d count=%d boot match=%v", w.Code, result.Oldest, result.Latest, len(result.Items), result.Boot == logSink.bootID)
		}
	}
	poll("", 0, 0, 0)
	for range 210 {
		s.browserNotifyHub().Publish(notify.BrowserEvent{})
	}
	poll("", 11, 210, 0)
	poll("?after=3", 11, 210, 200)
	poll("?after=209", 11, 210, 1)
}
