package controller

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/eyupio/zoomies/internal/config"
	"github.com/eyupio/zoomies/internal/scheduler"
	"github.com/eyupio/zoomies/internal/store"
)

func TestAccountShadowKeepsMachineInputsAndLogsCountedRefusals(t *testing.T) {
	for _, mode := range []string{"off", "shadow", "enforce"} {
		t.Run(mode, func(t *testing.T) {
			stamp := time.Now().UTC()
			h := newHarnessAt(t, func() time.Time { return stamp })
			_, _, host := h.fleet()
			h.c.UpdateConfig(func(c *config.Config) {
				c.Scheduler.ScaleUpDelay = 0
				c.Scheduler.AccountMemory = mode
				c.Scheduler.MemoryOvercommitPercent = 100
				c.Scheduler.HistoryRaise = "off"
			})
			usage := store.HostUsage{AccountMemory: map[store.BackendKind]*store.AccountMemory{store.BackendDocker: {Cgroup: "/account", LimitMB: 0, ObservedAt: stamp}}}
			if err := h.st.SetHostUsage(h.ctx, host.ID, usage); err != nil {
				t.Fatal(err)
			}
			h.deliverJob(jobEvent{Action: "queued", JobID: 1, Labels: []string{"self-hosted", "linux", "x64", "demo"}})
			snap, err := h.c.snapshot(h.ctx)
			if err != nil {
				t.Fatal(err)
			}
			if snap.Booking != nil {
				t.Fatal("account mode populated machine booking below overcommit")
			}
			if mode == "shadow" {
				if snap.AccountBooking == nil {
					t.Fatal("shadow has no independent history inputs")
				}
				h.c.UpdateConfig(func(c *config.Config) { c.Scheduler.AccountMemory = "off" })
				off, err := h.c.snapshot(h.ctx)
				if err != nil {
					t.Fatal(err)
				}
				left, _ := json.Marshal(scheduler.Decide(off))
				right, _ := json.Marshal(scheduler.Decide(snap))
				if !bytes.Equal(left, right) {
					t.Fatalf("shadow changed controller placement\n%s\n%s", left, right)
				}
				h.c.UpdateConfig(func(c *config.Config) { c.Scheduler.AccountMemory = mode })
			}
			var output bytes.Buffer
			h.c.log = slog.New(slog.NewJSONHandler(&output, nil))
			if err = h.c.Reconcile(h.ctx); err != nil {
				t.Fatal(err)
			}
			h.c.lifecycleCalls.Wait()
			count, present := gatherValue(t, h.c, "zoomies_account_memory_would_refuse_total", map[string]string{"host": host.ID, "mode": mode})
			if mode == "off" {
				if present || strings.Contains(output.String(), "account memory would refuse") {
					t.Fatal("off evaluated account admission")
				}
			} else {
				if !present || count <= 0 {
					t.Fatal("would-refuse counter missing")
				}
				for _, field := range []string{"account memory would refuse", "limit_mb", "non_reclaimable_mb", "pending_mb", "runner_charge_mb", "machine_admitted"} {
					if !strings.Contains(output.String(), field) {
						t.Fatalf("log omits %s: %s", field, output.String())
					}
				}
			}
			want := 1
			if mode == "enforce" {
				want = 0
			}
			if got := len(h.runners()); got != want {
				t.Fatalf("runners %d, want %d", got, want)
			}
		})
	}
}
