package compaction

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"strings"
	"testing"

	"github.com/Autumn-27/norma/llm"
)

//go:embed testdata/maintenance_cases.json
var maintenanceFixtures []byte

//go:embed maintenance_fixture_test.go
var maintenanceGrader []byte

type maintenanceRecord struct {
	Record string `json:"record"`
	Source string `json:"source"`
	Status string `json:"status"`
}

func TestMaintenanceRecordRoundTrip(t *testing.T) {
	t.Logf("maintenance-identities %x %x", sha256.Sum256(maintenanceFixtures), sha256.Sum256(maintenanceGrader))
	var cases []struct {
		ID     string
		Old    string
		Latest maintenanceRecord
	}
	if err := json.Unmarshal(maintenanceFixtures, &cases); err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		t.Run(tc.ID, func(t *testing.T) {
			const prefix = "Review record: "
			const boundary = "\nBackground: "
			record, err := json.Marshal(tc.Latest)
			if err != nil {
				t.Fatal(err)
			}
			c := New(Config{ContextWindow: 200000, KeepRecent: 2, PinnedUserPrefix: prefix, PinnedUserEndMarker: boundary}, func(context.Context, []llm.Message) (string, error) { return "synthetic summary", nil })
			msgs := []llm.Message{llm.UserText(prefix + tc.Old), {Role: llm.RoleAssistant, Content: []llm.ContentBlock{llm.TextBlock("noted")}}, llm.UserText(prefix + string(record) + boundary + "example"), {Role: llm.RoleAssistant, Content: []llm.ContentBlock{llm.TextBlock("ack")}}, llm.UserText("recent"), {Role: llm.RoleAssistant, Content: []llm.ContentBlock{llm.TextBlock("latest")}}}
			out, changed := c.autoCompact(t.Context(), msgs, 100000, "fixture")
			if !changed {
				t.Fatal("compaction not exercised")
			}
			encoded, err := json.Marshal(out)
			if err != nil {
				t.Fatal(err)
			}
			var restored []llm.Message
			if err = json.Unmarshal(encoded, &restored); err != nil {
				t.Fatal(err)
			}
			count := 0
			for _, m := range llm.MessagesForAPI(restored) {
				if s, ok := strings.CutPrefix(m.Text(), prefix); ok {
					count++
					var got maintenanceRecord
					if err = json.Unmarshal([]byte(s), &got); err != nil || got != tc.Latest {
						t.Fatalf("record differs after projection: %v %v", got, err)
					}
				}
			}
			if count != 1 {
				t.Fatalf("expected one current record, got %d", count)
			}
		})
	}
}
