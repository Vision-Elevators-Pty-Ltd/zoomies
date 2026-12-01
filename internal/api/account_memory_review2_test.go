package api

import (
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/eyupio/zoomies/internal/config"
	"github.com/eyupio/zoomies/internal/store"
)

func TestAccountOnlyHeartbeatPreservesMachineSampleAndThrottle(t *testing.T) {
	for _, mode := range []string{"off", "shadow"} {
		for _, malformed := range []bool{false, true} {
			t.Run(mode+map[bool]string{false: "/valid", true: "/invalid"}[malformed], func(t *testing.T) {
				h := newHarness(t, func(c *config.Config) { c.Scheduler.AccountMemory = mode; c.Scheduler.HostThrottling = true })
				id, token := h.agentToken("account-only")
				now := h.st.Now()
				since := now.Add(-time.Minute)
				changed := now
				cpu, mem, load, io := 99.0, int64(1024), 100.0, 25.0
				usage := store.HostUsage{CPUPercent: &cpu, MemoryAvailableMB: &mem, LoadAverage1: &load, IOWaitPercent: &io, SampledAt: now, CPUHeld: true, CPUHighSince: &since, IOWaitHighSince: &since}
				if err := h.st.SetHostUsage(h.ctx, id, usage); err != nil {
					t.Fatal(err)
				}
				throttle := store.HostThrottle{Level: 1, Since: &since, ChangedAt: &changed, Reason: "pressure"}
				if err := h.st.SetHostThrottle(h.ctx, id, throttle, 0); err != nil {
					t.Fatal(err)
				}
				before, err := h.st.GetHost(h.ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				var account any = map[string]any{"docker": store.AccountMemory{Cgroup: "/account", LimitMB: 42 * 1024, ObservedAt: now}}
				if malformed {
					account = "broken"
				}
				// Keep covering the first draft's nested wire shape during rolling upgrades.
				for _, body := range []map[string]any{
					{"protocol_version": 1, "usage": map[string]any{"account_memory": account}},
					{"protocol_version": 1, "account_memory": account},
				} {
					h.do(request{method: http.MethodPost, path: "/api/v1/agent/heartbeat", token: token, body: body}).mustStatus(t, 200, "account-only heartbeat")
					after, err := h.st.GetHost(h.ctx, id)
					if err != nil {
						t.Fatal(err)
					}
					if !reflect.DeepEqual(before.Usage, after.Usage) || !reflect.DeepEqual(before.Throttle, after.Throttle) {
						t.Fatalf("account report changed machine state: before %+v/%+v, after %+v/%+v", before.Usage, before.Throttle, after.Usage, after.Throttle)
					}
				}
			})
		}
	}
}

func TestUnserialisableAccountTimeCannotFailHeartbeat(t *testing.T) {
	h := newHarness(t)
	id, token := h.agentToken("bad-account-time")
	raw, _ := json.Marshal(store.AccountMemory{Cgroup: "/account", LimitMB: 1024, ObservedAt: time.Now().UTC()})
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	fields["observed_at"] = "2026-01-01T00:00:00+24:00"
	for _, nested := range []bool{true, false} {
		body := map[string]any{"protocol_version": 1, "usage": map[string]any{"cpu_percent": 3}}
		if nested {
			body["usage"].(map[string]any)["account_memory"] = map[string]any{"docker": fields}
		} else {
			body["account_memory"] = map[string]any{"docker": fields}
		}
		h.do(request{method: http.MethodPost, path: "/api/v1/agent/heartbeat", token: token, body: body}).mustStatus(t, 200, "unserialisable optional timestamp")
		got, err := h.st.GetHost(h.ctx, id)
		if err != nil || got.LastHeartbeat.IsZero() || !got.Usage.Fresh(h.st.Now()) {
			t.Fatalf("liveness or usage lost: %v", err)
		}
	}
}

func TestSettingsAPIRefusesAccountEnforcement(t *testing.T) {
	h := newHarness(t)
	token := h.token("admin", store.RoleAdmin)
	resp := h.do(request{method: http.MethodPatch, path: "/api/v1/settings", token: token, body: map[string]any{"scheduler.account_memory": "enforce"}})
	if resp.status < 400 || !strings.Contains(strings.ToLower(string(resp.body)), "enforce") {
		t.Fatalf("enforcement accepted or unclear refusal: %d %s", resp.status, resp.body)
	}
}

func TestAccountGarbageIsDroppedWithinItsOwnBudget(t *testing.T) {
	for _, mode := range []string{"off", "shadow"} {
		h := newHarness(t, func(c *config.Config) { c.Scheduler.AccountMemory = mode })
		_, token := h.agentToken("account-garbage")
		valid, _ := json.Marshal(store.AccountMemory{Cgroup: "/account", LimitMB: 42 * 1024, ObservedAt: time.Now().UTC()})
		huge := strings.Replace(string(valid), `"limit_mb":43008`, `"limit_mb":999999999999999999999999999999`, 1)
		negative := strings.Replace(string(valid), `"limit_mb":43008`, `"limit_mb":-1`, 1)
		deep := strings.Repeat(`{"ancestors":[`, 512) + `{}` + strings.Repeat(`]}`, 512)
		cases := []string{`true`, `[]`, `"wrong"`, `{"docker":null}`, `{"docker":{"observed_at":123}}`, `{"docker":` + huge + `}`, `{"docker":` + negative + `}`, `{"docker":` + deep + `}`, `{"docker":{"ancestors":[` + strings.Repeat(`{},`, 4000) + `{}]}}`, `{"docker":"` + strings.Repeat("x", 64<<10) + `"}`, `{` + strings.Repeat(`"unknown":{},`, 3000) + `"last":{}}`}
		for _, account := range cases {
			body := `{"protocol_version":1,"usage":{"cpu_percent":3},"account_memory":` + account + `}`
			h.do(request{method: http.MethodPost, path: "/api/v1/agent/heartbeat", token: token, rawBody: body}).mustStatus(t, 200, "bad optional account in "+mode)
		}
	}
}

func TestDeepAccountReportNeverRejectsHeartbeat(t *testing.T) {
	h := newHarness(t)
	_, token := h.agentToken("deep-account")
	deep := strings.Repeat("[", 10050) + "0" + strings.Repeat("]", 10050)
	body := `{"protocol_version":1,"usage":{"cpu_percent":3},"account_memory":` + deep + `}`
	h.do(request{method: http.MethodPost, path: "/api/v1/agent/heartbeat", token: token, rawBody: body}).mustStatus(t, 200, "deep optional account")
}
