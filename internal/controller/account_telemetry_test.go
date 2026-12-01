package controller

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eyupio/zoomies/internal/agent"
	"github.com/eyupio/zoomies/internal/config"
	"github.com/eyupio/zoomies/internal/scheduler"
	"github.com/eyupio/zoomies/internal/store"
)

type accountLogHandler struct {
	c     *Controller
	t     *testing.T
	mu    sync.Mutex
	lines []string
}

func (h *accountLogHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *accountLogHandler) Handle(_ context.Context, r slog.Record) error {
	if strings.Contains(r.Message, "account memory") {
		if !h.c.reconcileMu.TryLock() {
			h.t.Error("account log write holds scheduler lock")
		} else {
			h.c.reconcileMu.Unlock()
		}
		h.mu.Lock()
		h.lines = append(h.lines, r.Message)
		h.mu.Unlock()
	}
	return nil
}
func (h *accountLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *accountLogHandler) WithGroup(string) slog.Handler      { return h }

func TestAccountShadowLogsAfterUnlockAndOnlyOnStateChange(t *testing.T) {
	stamp := time.Now().UTC()
	h := newHarnessAt(t, func() time.Time { return stamp })
	_, pool, host := h.fleet()
	h.c.UpdateConfig(func(c *config.Config) {
		c.Scheduler.AccountMemory = "shadow"
		c.Scheduler.ScaleUpDelay = 0
		c.Scheduler.HistoryRaise = "off"
	})
	report := store.AccountMemoryReport{Values: map[store.BackendKind]*store.AccountMemory{store.BackendDocker: {Cgroup: "/account", LimitMB: 0, ObservedAt: stamp}}}
	h.c.receiveAccountMemory(host.ID, report, stamp)
	h.deliverJob(jobEvent{Action: "queued", JobID: 1, Labels: []string{"self-hosted", "linux", "x64", "demo"}})
	handler := &accountLogHandler{c: h.c, t: t}
	h.c.log = slog.New(handler)
	if err := h.c.Reconcile(h.ctx); err != nil {
		t.Fatal(err)
	}
	h.c.lifecycleCalls.Wait()
	if len(handler.lines) != 2 {
		t.Fatalf("want state change and summary, got %v", handler.lines)
	}
	check := scheduler.AccountCheck{Host: host.ID, Pool: pool.ID, Account: "/account", Fresh: true, ChargeKnown: true, Covered: true, WouldRefuse: true, MachineAdmitted: true}
	for range 100 {
		h.c.noteAccountChecks([]scheduler.AccountCheck{check}, []*store.Host{host}, []*store.Pool{pool}, stamp)
	}
	if len(handler.lines) != 2 {
		t.Fatalf("unchanged state wrote %d lines", len(handler.lines))
	}
	check.NonReclaimableMB = 100
	h.c.noteAccountChecks([]scheduler.AccountCheck{check}, []*store.Host{host}, []*store.Pool{pool}, stamp.Add(time.Minute))
	if len(handler.lines) != 3 {
		t.Fatal("minute summary missing or changing values caused another state log")
	}
	check.WouldRefuse = false
	h.c.noteAccountChecks([]scheduler.AccountCheck{check}, []*store.Host{host}, []*store.Pool{pool}, stamp.Add(time.Minute))
	if len(handler.lines) != 4 {
		t.Fatal("changed decision was not logged")
	}
	plan, _ := h.c.getLastPlan()
	if len(plan.AccountChecks) != 0 {
		t.Fatal("last plan retained account diagnostics")
	}
	h.c.noteAccountChecks(nil, []*store.Host{}, []*store.Pool{}, stamp)
	if len(h.c.accountDiagnostics.states) != 0 || len(h.c.accountDiagnostics.hosts) != 0 {
		t.Fatal("retired hosts/pools retained state")
	}
}

func TestAccountLatestAndHourlyMaxAreBoundedAndDoNotWriteMachineUsage(t *testing.T) {
	stamp := time.Now().UTC().Truncate(time.Minute)
	clock := stamp
	h := newHarnessAt(t, func() time.Time { return clock })
	_, _, host := h.fleet()
	before, err := h.st.GetHost(h.ctx, host.ID)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 121 {
		at := stamp.Add(time.Duration(i) * time.Minute)
		clock = at
		for j := range 10 {
			m := &store.AccountMemory{Cgroup: "/account", LimitMB: 1000, CurrentMB: int64(i + j), FileMB: 1, EventsHigh: uint64(i), PressureFullAvg10: 1, ObservedAt: at}
			if _, err := h.c.Heartbeat(h.ctx, host.ID, agent.HeartbeatRequest{ProtocolVersion: 1, AccountMemory: &store.AccountMemoryReport{Values: map[store.BackendKind]*store.AccountMemory{store.BackendDocker: m}}}); err != nil {
				t.Fatal(err)
			}
		}
	}
	view := h.c.accountMemoryView(host.ID, stamp.Add(120*time.Minute))
	if view == nil || view.RetainedMinutes != 60 || len(view.RollingMax) != 1 || view.RollingMax[0].NonReclaimableMB != 128 || view.Latest[store.BackendDocker].CurrentMB != 129 {
		t.Fatalf("bounded window: %+v", view)
	}
	if len(h.c.accountDiagnostics.hosts[host.ID].minutes) != 60 {
		t.Fatal("minute history unbounded")
	}
	after, err := h.st.GetHost(h.ctx, host.ID)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := json.Marshal(before.Usage)
	b, _ := json.Marshal(after.Usage)
	if string(a) != string(b) {
		t.Fatal("account samples wrote machine usage")
	}
	if h.c.HostView(after).AccountMemory == nil {
		t.Fatal("host API omits account window")
	}
}

func TestAccountDropsAreCountedWithoutInterruptingHeartbeat(t *testing.T) {
	h := newHarness(t)
	_, _, host := h.fleet()
	var report store.AccountMemoryReport
	if err := json.Unmarshal([]byte(`{"docker":"bad"}`), &report); err != nil {
		t.Fatal(err)
	}
	if _, err := h.c.Heartbeat(h.ctx, host.ID, agent.HeartbeatRequest{ProtocolVersion: 1, AccountMemory: &report}); err != nil {
		t.Fatal(err)
	}
	if n, present := gatherValue(t, h.c, "zoomies_account_memory_dropped_total", nil); !present || n != 1 {
		t.Fatalf("dropped report counter: %v/%v", n, present)
	}
}
