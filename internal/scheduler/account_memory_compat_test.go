package scheduler

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/eyupio/zoomies/internal/store"
)

// These are the existing oldest-first, history-booking and sibling-machine
// fixtures. The golden was emitted by Decide compiled from origin/main
// adb085d8, with the identical input matrix and current telemetry structs.
func accountCompatibilityFixtures() []Snapshot {
	var out []Snapshot
	for _, oldest := range []string{"off", "on"} {
		for _, admission := range []string{AdmissionBooked, AdmissionMeasured} {
			for _, memory := range []int64{0, 28 * gb, 58 * gb} {
				for _, history := range []bool{false, true} {
					p, q := limited("p", 2, 24*gb), limited("q", 1, 8*gb)
					a, b := nlAgent("a", "machine", 58*gb), nlAgent("b", "machine", 58*gb)
					a.MemoryMB, b.MemoryMB = memory, memory
					for _, h := range []*store.Host{a, b} {
						h.Usage.AccountMemory = map[store.BackendKind]*store.AccountMemory{store.BackendDocker: {Cgroup: "/user.slice/account", LimitMB: 0, CurrentMB: 48 * gb, ObservedAt: now}}
					}
					s := oldestFirstSnap([]*store.Pool{p, q}, nil, []*store.Job{queued("p", 10*time.Minute, "p"), queued("q", time.Minute, "q")}, []*store.Host{a, b})
					s.Policy.OldestFirst = oldest
					s.Policy.MemoryOvercommitPercent = 175
					s.Policy.MemoryAdmission = admission
					s.Policy.MachineLabel = "host"
					if history {
						s.Booking = &BookingInputs{PoolRuns: map[string][]store.JobPeak{p.ID: peaksOf(8, 4*gb), q.ID: peaksOf(8, 2*gb)}}
						s.Policy.MemoryBooking = BookingHistory
					}
					out = append(out, s)
				}
			}
		}
	}
	return out
}

func TestOffAndShadowMatchOriginMainPlacementBytes(t *testing.T) {
	want, err := os.ReadFile("testdata/account_memory_origin.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"off", "shadow"} {
		var plans []json.RawMessage
		for _, s := range accountCompatibilityFixtures() {
			s.Policy.AccountMemory = mode
			p := Decide(s)
			raw, err := json.Marshal(p)
			if err != nil {
				t.Fatal(err)
			}
			plans = append(plans, raw)
			if mode == "off" && len(p.AccountChecks) > 0 {
				t.Fatal("off evaluated the rule")
			}
		}
		got, err := json.MarshalIndent(plans, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, '\n')
		if !bytes.Equal(want, got) {
			t.Fatalf("%s changed origin/main placement decisions", mode)
		}
	}
}
