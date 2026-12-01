package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/eyupio/zoomies/internal/agent"
)

func TestHeartbeatIsolationPreservesEveryOrdinaryField(t *testing.T) {
	bodies := []string{
		`{"protocol_version":1,"USAGE":{"cpu_percent":3,"ACCOUNT_MEMORY":` + strings.Repeat("[", 12000) + "0" + strings.Repeat("]", 12000) + `}}`,
		`{"protocol_version":1,"usage":{"cpu_percent":3,"account_memory":false,"load_average_1m":7},"runners":[],"version":"escaped \\\" [ { } ,"}`,
		`{"protocol_version":1,"unknown":{"array":[1,{"s":"}"}]},"account_memory":{"docker":null},"capacity":3,"usage":{"memory_available_mb":0}}`,
		`{"protocol_version":1,"account_memory":[1,2],"usage":null,"capacity":2}`,
		`{"protocol_version":1,"usage":{"cpu_percent":3},"account_memory":` + strings.Repeat("[", 12000) + "0" + strings.Repeat("]", 12000) + `}`,
	}
	for _, body := range bodies {
		clean, _, _, ok := stripHeartbeatAccounts([]byte(body), true)
		if !ok || !json.Valid(clean) {
			t.Fatalf("isolation damaged JSON: %s", clean)
		}
		var req agent.HeartbeatRequest
		r := httptest.NewRequest(http.MethodPost, "/api/v1/agent/heartbeat", strings.NewReader(body))
		w := httptest.NewRecorder()
		if !decodeHeartbeat(w, r, &req) {
			t.Fatalf("heartbeat refused: %s", w.Body.String())
		}
		var original, expected map[string]json.RawMessage
		if json.Valid([]byte(body)) {
			if err := json.Unmarshal([]byte(body), &original); err != nil {
				t.Fatal(err)
			}
			delete(original, "account_memory")
			if len(original["usage"]) > 0 && !bytes.Equal(original["usage"], []byte("null")) {
				var usage map[string]json.RawMessage
				if err := json.Unmarshal(original["usage"], &usage); err != nil {
					t.Fatal(err)
				}
				delete(usage, "account_memory")
				original["usage"], _ = json.Marshal(usage)
			}
			if err := json.Unmarshal(clean, &expected); err != nil {
				t.Fatal(err)
			}
			a, _ := json.Marshal(original)
			b, _ := json.Marshal(expected)
			var left, right any
			_ = json.Unmarshal(a, &left)
			_ = json.Unmarshal(b, &right)
			if !reflect.DeepEqual(left, right) {
				t.Fatalf("ordinary fields changed: %s / %s", a, b)
			}
		}
	}
}

func TestHeartbeatIsolationStillRejectsMalformedOrdinaryEnvelope(t *testing.T) {
	for _, body := range []string{`{"protocol_version":1,}`, `{"protocol_version":1} {}`, `{"usage":{"cpu_percent":"bad"},"account_memory":false}`, `{"account_memory":false,"capacity":}`, `{"usage":{"cpu_percent":3,}}`} {
		var req agent.HeartbeatRequest
		r := httptest.NewRequest(http.MethodPost, "/api/v1/agent/heartbeat", strings.NewReader(body))
		w := httptest.NewRecorder()
		if decodeHeartbeat(w, r, &req) {
			t.Fatalf("malformed ordinary envelope accepted: %s", body)
		}
	}
}
