package scheduler

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/eyupio/zoomies/internal/store"
)

func accountHost(id string, limit, current int64) *store.Host {
	h := nlAgent(id, "ci-nl-03", 58*gb)
	h.Usage.AccountMemory = map[store.BackendKind]*store.AccountMemory{store.BackendDocker: {Cgroup: "/user.slice/user-1002.slice", LimitMB: limit, CurrentMB: current, ObservedAt: now}}
	return h
}

func accountLedger(mode string) ledger {
	return ledger{accountMode: mode, overcommitPercent: 175, cpuOvercommitPercent: 200, startChargePercent: 100, machineLabel: "host"}
}

func TestAccountBudgetIsIndependentOfMachineReserveAndExcludesCache(t *testing.T) {
	p := limited("trusted", 1, 8*gb)
	for _, tc := range []struct {
		name                              string
		limit, current, file, shmem, slab int64
		stale                             bool
		want                              int
	}{
		{"enough with its own margin", 20 * gb, 11 * gb, 0, 0, 0, false, 1},
		{"one MiB short", 20 * gb, 20*gb - accountMargin(20*gb) - 8*gb + 1, 0, 0, 0, false, 0},
		{"cached parent", 48 * gb, 46 * gb, 30 * gb, 0, 2 * gb, false, 1},
		{"shared memory is not cache", 20 * gb, 20 * gb, 12 * gb, 12 * gb, 0, false, 0},
		{"explicit zero limit", 0, 0, 0, 0, 0, false, 0},
		{"stale", 42 * gb, 0, 0, 0, 0, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := accountHost("a", tc.limit, tc.current)
			m := h.Usage.AccountMemory[p.Backend]
			m.FileMB, m.ShmemMB, m.SlabReclaimableMB = tc.file, tc.shmem, tc.slab
			if tc.stale {
				m.ObservedAt = now.Add(-store.HostUsageMaxAge)
			}
			hs := newHostSetFrom([]*store.Host{h}, []*store.Pool{p}, nil, now, accountLedger("enforce"))
			if got := len(hs.place(p, 1)); got != tc.want {
				t.Fatalf("starts %d, want %d", got, tc.want)
			}
			if tc.want == 0 && !strings.Contains(hs.shortOfMemory(h, p), "account") {
				t.Fatal("reason omits account")
			}
		})
	}
}

func TestLaggingAccountSamplesNeverCreditNewerRunnerUsage(t *testing.T) {
	p := limited("trusted", 1, 24*gb)
	for _, tc := range []struct {
		name                    string
		aggregate, working      int64
		stats, created, started time.Duration
		state                   store.RunnerState
		wantPending             int64
	}{
		{"split frame", 1 * gb, 20 * gb, time.Second, -time.Minute, -time.Minute, store.RunnerBusy, 24 * gb},
		{"older runner cannot release current debit", 21 * gb, 20 * gb, -time.Second, -time.Minute, -time.Minute, store.RunnerBusy, 24 * gb},
		{"coherent sample", 20 * gb, 20 * gb, 0, -time.Minute, -time.Minute, store.RunnerBusy, 4 * gb},
		{"created after aggregate", 1 * gb, 20 * gb, time.Second, time.Second, time.Second, store.RunnerBusy, 24 * gb},
		{"stale runner sample", 20 * gb, 20 * gb, -2 * time.Minute, -3 * time.Minute, -3 * time.Minute, store.RunnerBusy, 24 * gb},
		{"still registering", 1 * gb, 1 * gb, 0, -time.Minute, -time.Minute, store.RunnerRegistering, 24 * gb},
		{"credit cannot exceed aggregate", 1 * gb, 20 * gb, 0, -time.Minute, -time.Minute, store.RunnerBusy, 23 * gb},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := accountHost("a", 42*gb, tc.aggregate)
			r := busyOn("r", p, h)
			r.CreatedAt = now.Add(tc.created)
			start := now.Add(tc.started)
			r.ContainerStartedAt = &start
			r.State = tc.state
			r.MemoryBytes = tc.working << 20
			r.ResourceSample = []byte(fmt.Sprintf(`{"sampled_at":%q,"working_set_bytes":%d}`, now.Add(tc.stats).Format(time.RFC3339Nano), r.MemoryBytes))
			hs := newHostSetFrom([]*store.Host{h}, []*store.Pool{p}, map[string][]*store.Runner{p.ID: {r}}, now, accountLedger("enforce"))
			b := hs.accounts[h.ID][p.Backend][0]
			if b.pending != tc.wantPending {
				t.Fatalf("pending %d, want %d", b.pending, tc.wantPending)
			}
			if len(hs.place(p, 1)) != 0 {
				t.Fatal("24 GiB candidate admitted over the account")
			}
		})
	}
}

func TestAccountExpectedPeaksAdmitSeveralIncidentStartsAcrossPasses(t *testing.T) {
	// Recorded incident order, five starts in four minutes. Grants remain 24 GiB;
	// history peaks total 50.4 GB, so admit several, but never all five together.
	peaks := []int64{16000, 13700, 10500, 6400, 3800}
	h := accountHost("a", 42*gb, 0)
	var runners = map[string][]*store.Runner{}
	var pools []*store.Pool
	var admitted int
	var sum int64
	for i, peak := range peaks {
		passNow := now.Add(time.Duration(i) * time.Minute)
		h.LastHeartbeat = passNow
		h.Usage.SampledAt = passNow
		h.Usage.AccountMemory[store.BackendDocker].ObservedAt = passNow
		for _, rows := range runners {
			for _, r := range rows {
				r.ResourceSample = []byte(fmt.Sprintf(`{"sampled_at":%q,"working_set_bytes":%d}`, passNow.Format(time.RFC3339Nano), r.MemoryBytes))
			}
		}
		p := limited(fmt.Sprintf("p%d", i), 1, 24*gb)
		pools = append(pools, p)
		b := newBooker(BookingHistory, 0, &BookingInputs{PoolRuns: map[string][]store.JobPeak{p.ID: peaksOf(5, peak)}}, nil, []*store.Pool{p}, nil)
		// Model existing runners at their measured peaks with coherent samples.
		for _, old := range pools[:len(pools)-1] {
			b.typical[old.ID] = peaks[lenIndex(pools, old.ID)]
		}
		opts := accountLedger("enforce")
		opts.accountBook = b
		hs := newHostSetFrom([]*store.Host{h}, pools, runners, passNow, opts)
		if len(hs.place(p, 1)) == 0 {
			continue
		}
		admitted++
		sum += peak
		r := busyOn(fmt.Sprintf("r%d", i), p, h)
		r.CreatedAt = now.Add(-time.Minute)
		start := now.Add(-time.Minute)
		r.ContainerStartedAt = &start
		r.ResourceSample = []byte(fmt.Sprintf(`{"sampled_at":%q,"working_set_bytes":%d}`, now.Format(time.RFC3339Nano), peak<<20))
		r.MemoryBytes = peak << 20
		runners[p.ID] = append(runners[p.ID], r)
		h.Usage.AccountMemory[p.Backend].CurrentMB = sum
	}
	if admitted <= 1 || admitted >= 5 || sum > 42*gb {
		t.Fatalf("admitted %d, peaks %d MiB", admitted, sum)
	}
}
func lenIndex(pools []*store.Pool, id string) int {
	for i, p := range pools {
		if p.ID == id {
			return i
		}
	}
	return -1
}

func TestAccountLimitsApplyWithUnknownMachineMemoryAndReducedSizes(t *testing.T) {
	for _, unknown := range []bool{false, true} {
		for _, limit := range []int64{0, 10 * gb} {
			p := limited("p", 1, 16*gb)
			p.Resources.MinMemoryMB = 8 * gb
			h := accountHost("a", limit, 0)
			if unknown {
				h.MemoryMB = 0
				h.Usage.MemoryAvailableMB = nil
			}
			hs := newHostSetFrom([]*store.Host{h}, []*store.Pool{p}, nil, now, accountLedger("enforce"))
			got := hs.placeAvoiding(p, 1, nil)
			if limit == 0 && len(got) != 0 {
				t.Fatal("zero limit bypassed")
			}
			if limit > 0 && (len(got) != 1 || got[0].size == nil || got[0].size.MemoryMB > limit-accountMargin(limit)) {
				t.Fatalf("reduced placement %+v", got)
			}
		}
	}
}

func TestSharedAncestorsKeepOneBudgetAcrossSiblings(t *testing.T) {
	p := limited("p", 1, 24*gb)
	a, b := accountHost("a", 42*gb, 0), accountHost("b", 42*gb, 0)
	a.Capacity, b.Capacity = 1, 1
	b.Usage.AccountMemory[p.Backend].Cgroup = "/user.slice/user-1003.slice"
	for _, h := range []*store.Host{a, b} {
		h.Usage.AccountMemory[p.Backend].Ancestors = []store.AccountMemory{{Cgroup: "/user.slice", LimitMB: 48 * gb, ObservedAt: now}}
	}
	hs := newHostSetFrom([]*store.Host{a, b}, []*store.Pool{p}, nil, now, accountLedger("enforce"))
	if len(hs.place(p, 2)) != 1 {
		t.Fatal("shared parent was booked twice")
	}
}

func TestAccountBlockedOldestKeepsTheOriginalMachineHold(t *testing.T) {
	old, young := limited("old", 2, 40*gb), limited("young", 1, 8*gb)
	old.HostSelector = store.StringMap{"account": "trusted"}
	young.HostSelector = store.StringMap{"account": "pr"}
	a, b := accountHost("trusted", 42*gb, 41*gb), accountHost("pr", 42*gb, 0)
	a.Labels["account"], b.Labels["account"] = "trusted", "pr"
	b.Usage.AccountMemory[store.BackendDocker].Cgroup = "/user.slice/user-1003.slice"
	for _, h := range []*store.Host{a, b} {
		v := int64(28 * gb)
		h.Usage.MemoryAvailableMB = &v
	}
	s := oldestFirstSnap([]*store.Pool{old, young}, nil, []*store.Job{queued("old", 10*time.Minute, "old"), queued("young", time.Minute, "young")}, []*store.Host{a, b})
	s.Policy.MemoryOvercommitPercent = 175
	s.Policy.MachineLabel = "host"
	baseline := Decide(s)
	s.Policy.AccountMemory = "enforce"
	plan := Decide(s)
	left, _ := json.Marshal(baseline.Holds)
	right, _ := json.Marshal(plan.Holds)
	if !bytes.Equal(left, right) || len(createsFor(plan, young.ID)) != len(createsFor(baseline, young.ID)) {
		t.Fatalf("hold changed: %s / %s", left, right)
	}
	// An independent machine must still run its own young job.
	b.Labels["host"] = "another-machine"
	if len(createsFor(Decide(s), young.ID)) != 1 {
		t.Fatal("account shortage blocked another machine")
	}
}

// Reuse the scheduler's oldest-first, history and sibling-machine fixtures.
// The external origin replay also compiles this fixture matrix on adb085d8;
// its canonical JSON is checked byte-for-byte (see certification evidence).
func TestAccountOffAndShadowKeepPlacementBytes(t *testing.T) {
	for _, oldest := range []bool{false, true} {
		for _, admission := range []string{AdmissionBooked, AdmissionMeasured} {
			for _, memory := range []int64{0, 28 * gb, 58 * gb} {
				p, q := limited("p", 2, 24*gb), limited("q", 1, 8*gb)
				a, b := accountHost("a", 0, 48*gb), accountHost("b", 0, 48*gb)
				a.MemoryMB = memory
				b.MemoryMB = memory
				s := oldestFirstSnap([]*store.Pool{p, q}, nil, []*store.Job{queued("p", 10*time.Minute, "p"), queued("q", time.Minute, "q")}, []*store.Host{a, b})
				s.Policy.OldestFirst = "off"
				if oldest {
					s.Policy.OldestFirst = "on"
				}
				s.Policy.MemoryOvercommitPercent = 175
				s.Policy.MemoryAdmission = admission
				s.Policy.MachineLabel = "host"
				s.Booking = &BookingInputs{PoolRuns: map[string][]store.JobPeak{p.ID: peaksOf(8, 4*gb), q.ID: peaksOf(8, 2*gb)}}
				s.Policy.MemoryBooking = BookingHistory
				s.Policy.AccountMemory = "off"
				off := Decide(s)
				want, _ := json.Marshal(off)
				if len(off.AccountChecks) != 0 {
					t.Fatal("off evaluated the rule")
				}
				s.Policy.AccountMemory = "shadow"
				shadow := Decide(s)
				got, _ := json.Marshal(shadow)
				if !bytes.Equal(want, got) {
					t.Fatalf("shadow changed placement\n%s\n%s", want, got)
				}
				creates := 0
				for _, a := range shadow.Actions {
					if a.Kind == ActionCreate {
						creates++
					}
				}
				if creates > 0 && len(shadow.AccountChecks) == 0 {
					t.Fatal("shadow did not assess actual placements")
				}
				if creates == 0 && len(shadow.AccountChecks) > 0 {
					t.Fatal("shadow assessed a stalled queue")
				}
			}
		}
	}
}

func TestAccountChecksTheFinalHistorySizedGrantWithUnknownMachineMemory(t *testing.T) {
	p := limited("p", 1, 0)
	h := accountHost("a", 4*gb, 0)
	h.MemoryMB = 0
	h.Usage.MemoryAvailableMB = nil
	for _, mode := range []string{"off", "shadow", "enforce"} {
		hs := newHostSetFrom([]*store.Host{h}, []*store.Pool{p}, nil, now, accountLedger(mode))
		hs.need = &Requirement{MemoryMB: 8 * gb}
		got := hs.placeAvoiding(p, 1, nil)
		want := 1
		if mode == "enforce" {
			want = 0
		}
		if len(got) != want {
			t.Fatalf("%s placed %+v", mode, got)
		}
	}
}

func TestAccountCandidateUsesWaitingJobPeaksInsteadOfTheirGrant(t *testing.T) {
	p := limited("p", 1, 24*gb)
	job := queued(p.ID, time.Minute, "known")
	key := store.JobUsageKey{PoolID: p.ID, Repo: job.Repo, Workflow: job.Workflow, JobName: job.JobName}
	b := newAccountBooker(&BookingInputs{PoolRuns: map[string][]store.JobPeak{p.ID: peaksOf(5, 4*gb)}}, map[store.JobUsageKey][]store.JobPeak{key: peaksOf(5, 12*gb)}, []*store.Pool{p}, map[string][]*store.Job{p.ID: {job}})
	hs := newHostSetFrom([]*store.Host{accountHost("a", 42*gb, 0)}, []*store.Pool{p}, nil, now, ledger{accountMode: "enforce", accountBook: b, overcommitPercent: 175})
	if got := hs.accountCharge(p, 24*gb); got != 12*gb {
		t.Fatalf("candidate charge %d, want expected 12 GiB", got)
	}
}

func TestKnownAccountNeverTreatsAnUnboundedUnknownSizeAsAFreeStart(t *testing.T) {
	p := limited("p", 1, 0)
	h := accountHost("a", 42*gb, 0)
	h.MemoryMB = 0
	h.Usage.MemoryAvailableMB = nil
	for _, minimumCPU := range []float64{0, .5} {
		p.Resources.MinCPUs = minimumCPU
		hs := newHostSetFrom([]*store.Host{h}, []*store.Pool{p}, nil, now, accountLedger("enforce"))
		if len(hs.place(p, 1)) != 0 {
			t.Fatal("unknown grant bypassed known account budget")
		}
		if len(hs.accountChecks) == 0 || hs.accountChecks[0].ChargeKnown {
			t.Fatal("unknown expected size was not diagnosed")
		}
	}
}

func TestStalledShadowQueueDoesNotAssessCandidateRetries(t *testing.T) {
	p := limited("p", 1, 24*gb)
	h := accountHost("a", 0, 0)
	zero := int64(0)
	h.Usage.MemoryAvailableMB = &zero
	hs := newHostSetFrom([]*store.Host{h}, []*store.Pool{p}, nil, now, accountLedger("shadow"))
	if got := len(hs.place(p, 1)); got != 0 {
		t.Fatalf("fixture placed %d runners", got)
	}
	if len(hs.accountChecks) != 0 {
		t.Fatalf("stalled queue produced %d synchronous diagnostics with no starts", len(hs.accountChecks))
	}
}
