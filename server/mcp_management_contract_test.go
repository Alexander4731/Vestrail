package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMCPManagementFailureDisclosure(t *testing.T) {
	_, _, request := trafficEvidenceServer(t)
	const canary = "private-fixture-detail"
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, canary, http.StatusBadGateway)
	}))
	defer backend.Close()
	for _, enabled := range []bool{false, true} {
		body := fmt.Sprintf(`{"name":"contract-%t","transport":"http","enabled":%t,"url":%q}`, enabled, enabled, backend.URL+"/"+canary)
		response := request("POST", "/api/mcp", body)
		var result struct {
			ID      int64
			Status  string `json:"discovery_status"`
			Warning string
		}
		if response.Code != 200 || json.Unmarshal(response.Body.Bytes(), &result) != nil || result.ID == 0 || strings.Contains(response.Body.String(), canary) {
			t.Fatalf("save: %d %s", response.Code, response.Body)
		}
		path := fmt.Sprintf("/api/mcp/%d", result.ID)
		t.Cleanup(func() { request("DELETE", path, "") })
		if !enabled {
			if result.Status != "not_attempted" || result.Warning != "" {
				t.Fatal(result)
			}
			continue
		}
		if result.Status != "failed" || result.Warning == "" {
			t.Fatal(result)
		}
		refresh := request("POST", path+"/refresh", "")
		if refresh.Code != 502 || strings.Contains(refresh.Body.String(), canary) {
			t.Fatal(refresh.Code, refresh.Body)
		}
	}
}
