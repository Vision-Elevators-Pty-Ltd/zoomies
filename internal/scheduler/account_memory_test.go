package scheduler

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/eyupio/zoomies/internal/store"
)

func accountHost(id string, limit, current int64) *store.Host {
	h := nlAgent(id, "ci-nl-03", 58*gb)
	h.Usage.AccountMemory = map[store.BackendKind]*store.AccountMemory{store.BackendDocker: {Cgroup: "/user.slice/user-1002.slice", LimitMB: limit, CurrentMB: current}}
	return h
}

func TestAccountAdmissionKeepsTheReserveAndCannotUseMachineOvercommit(t *testing.T) {
	for _, tc := range []struct {
		name           string
		limit, current int64
		stale          bool
		want           int
	}{
		{"exactly enough", 20 * gb, 6 * gb, false, 1},
		{"one MiB short", 20 * gb, 6*gb + 1, false, 0},
		{"at high", 20 * gb, 20 * gb, false, 0},
		{"already above high", 20 * gb, 21 * gb, false, 0},
		{"zero high", 0, 0, false, 0},
		{"stale is not idle", 42 * gb, 0, true, 0},
	} {
		for _, measured := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/measured=%v", tc.name, measured), func(t *testing.T) {
				p := limited("trusted", 1, 8*gb)
				h := accountHost("trusted", tc.limit, tc.current)
				if tc.stale {
					h.Usage.SampledAt = now.Add(-store.HostUsageMaxAge)
				}
				hs := newHostSetFrom([]*store.Host{h}, []*store.Pool{p}, nil, now, ledger{overcommitPercent: 175, cpuOvercommitPercent: 200, startChargePercent: 75, admitByMeasure: measured})
				if got := len(hs.place(p, 1)); got != tc.want {
					t.Fatalf("starts = %d, want %d", got, tc.want)
				}
				if tc.want == 0 && !strings.Contains(hs.why(p).what, "account") {
					t.Fatalf("operator reason omits account: %s", hs.why(p).what)
				}
			})
		}
	}
}

func TestAccountPendingChargesUseTheAccountTimestampAndRecordedStartCharge(t *testing.T) {
	for _, tc := range []struct {
		name             string
		state            store.RunnerState
		created, started time.Duration
		charges          map[string]Reservation
		wantPending      int64
	}{
		{"provisioning before sample", store.RunnerProvisioning, -time.Minute, -time.Minute, nil, 12 * gb},
		{"registering before sample", store.RunnerRegistering, -time.Minute, -time.Minute, nil, 12 * gb},
		{"created since sample", store.RunnerBusy, time.Second, -time.Minute, nil, 12 * gb},
		{"started since sample", store.RunnerBusy, -time.Minute, time.Second, nil, 12 * gb},
		{"already sampled", store.RunnerBusy, -time.Minute, -time.Minute, nil, 0},
		{"recorded history charge", store.RunnerRegistering, -time.Minute, -time.Minute, map[string]Reservation{"r": {MemoryMB: 14 * gb}}, 14 * gb},
		{"missing record charges whole", store.RunnerRegistering, -time.Minute, -time.Minute, map[string]Reservation{}, 16 * gb},
		{"record cannot lower current percentage", store.RunnerRegistering, -time.Minute, -time.Minute, map[string]Reservation{"r": {MemoryMB: 8 * gb}}, 12 * gb},
		{"removed is not charged", store.RunnerRemoved, -time.Minute, time.Second, nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := limited("trusted", 1, 16*gb)
			h := accountHost("trusted", 42*gb, 2*gb)
			// This sibling's older machine sample must not make an already sampled
			// account runner pending a second time.
			sibling := nlAgent("pr", "ci-nl-03", 57*gb)
			sibling.Usage.SampledAt = now.Add(-30 * time.Second)
			r := busyOn("r", p, h)
			r.State = tc.state
			r.CreatedAt = now.Add(tc.created)
			started := now.Add(tc.started)
			r.ContainerStartedAt = &started
			hs := newHostSetFrom([]*store.Host{h, sibling}, []*store.Pool{p}, map[string][]*store.Runner{p.ID: {r}}, now,
				ledger{overcommitPercent: 175, startChargePercent: 75, machineLabel: "host", startCharges: tc.charges})
			want := 42*gb - 2*gb - h.MemoryReserve() - tc.wantPending
			if got := hs.accounts[h.ID][p.Backend][0].remaining; got != want {
				t.Fatalf("account headroom = %d, want %d", got, want)
			}
		})
	}
}

func TestSharedLimitingCgroupsSharePendingAndNewStartsOnlyOnTheirOwnMachine(t *testing.T) {
	for _, tc := range []struct {
		name, path, machine string
		want                int
	}{
		{"shared ancestor", "/user.slice", "ci-nl-03", 1},
		{"different accounts", "/user.slice/user-1003.slice", "ci-nl-03", 2},
		{"different machines", "/user.slice", "ci-nl-04", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := limited("trusted", 1, 16*gb)
			a, b := accountHost("a", 32*gb, 0), accountHost("b", 32*gb, 0)
			a.Usage.AccountMemory[store.BackendDocker].Cgroup = "/user.slice"
			b.Usage.AccountMemory[store.BackendDocker].Cgroup = tc.path
			b.Labels["host"] = tc.machine
			a.Capacity, b.Capacity = 1, 1
			hs := newHostSetFrom([]*store.Host{a, b}, []*store.Pool{p}, nil, now, ledger{overcommitPercent: 175, startChargePercent: 75, machineLabel: "host"})
			if got := len(hs.place(p, 2)); got != tc.want {
				t.Fatalf("starts = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestNoAccountLimitRetainsTheExistingMachineAdmission(t *testing.T) {
	for _, percent := range []int{100, 175} {
		for _, charge := range []int{75, 100} {
			for _, measured := range []bool{false, true} {
				t.Run(fmt.Sprintf("overcommit=%d/charge=%d/measured=%v", percent, charge, measured), func(t *testing.T) {
					p := limited("trusted", 1, 8*gb)
					h := nlAgent("trusted", "", 58*gb)
					hs := newHostSetFrom([]*store.Host{h}, []*store.Pool{p}, nil, now, ledger{overcommitPercent: percent, startChargePercent: charge, admitByMeasure: measured})
					if hs.accounts != nil {
						t.Fatal("old agent acquired an account constraint")
					}
					for i := 0; i < 10; i++ {
						before := hs.machineMemoryLeftAt(h, p, 8*gb)
						if got := hs.memoryLeftAt(h, p, 8*gb); got != before {
							t.Fatalf("headroom = %d, previous rule %d", got, before)
						}
						if len(hs.place(p, 1)) == 0 {
							break
						}
					}
				})
			}
		}
	}
}

// The 1 Dec burst: one 60 GiB machine, three independent agent accounts, and
// five trusted jobs started one minute apart while their use was still rising.
// They later peaked at 16.0 + 13.7 + 10.5 + 6.4 + 3.8 GiB. The history booking
// is about 75 GiB and fits the 175% machine ledger. Refresh the account sample
// every minute and mark each runner busy, so an obsolete "still starting"
// flag cannot make the replay pass accidentally.
func TestTheCiNl03BurstCannotStartAllFiveJobsInOneAccount(t *testing.T) {
	for _, tc := range []struct {
		name    string
		account bool
		want    int
	}{
		{"old agent reproduces five starts", false, 5},
		{"42 GiB account stops the burst", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			typed := []int64{32 * gb, 24 * gb, 24 * gb, 16 * gb, 8 * gb}
			historyPeaks := []int64{19660, 16 * gb, 13107, 8 * gb, 4 * gb}
			eventualPeaks := []int64{16384, 14029, 10752, 6554, 3891}
			var pools []*store.Pool
			in := &BookingInputs{PoolRuns: map[string][]store.JobPeak{}, RunnerJobs: map[string]store.JobUsageKey{}}
			history := map[store.JobUsageKey][]store.JobPeak{}
			for i, mb := range typed {
				p := limited(fmt.Sprintf("trusted-%d", i), 2, mb)
				p.HostSelector = store.StringMap{"account": "trusted"}
				pools = append(pools, p)
				in.PoolRuns[p.ID] = peaksOf(5, historyPeaks[i])
				history[key("job", p)] = peaksOf(5, historyPeaks[i])
			}
			trusted := accountHost("ci-nl-03-trusted", 42*gb, 0)
			trusted.Capacity = 8
			trusted.Labels["account"] = "trusted"
			pr, emu := nlAgent("ci-nl-03-pr", "ci-nl-03", 58*gb), nlAgent("ci-nl-03-emu", "ci-nl-03", 58*gb)
			pr.Capacity, emu.Capacity = 6, 2
			if !tc.account {
				trusted.Usage.AccountMemory = nil
			}
			byPool := map[string][]*store.Runner{}
			charges := map[string]Reservation{}
			b := newBooker(BookingHistory, 25, in, history, pools, nil)
			var started int
			var booked, peak int64
			for i, p := range pools {
				at := now.Add(time.Duration(i) * time.Minute)
				// 512 MiB per running job at this point, still well below its peak.
				current := int64(started) * 512
				for _, h := range []*store.Host{trusted, pr, emu} {
					h.Usage.SampledAt = at
					h.LastHeartbeat = at
					free := 60*gb - current
					h.Usage.MemoryAvailableMB = &free
				}
				if tc.account {
					trusted.Usage.AccountMemory[store.BackendDocker].CurrentMB = current
				}
				hs := newHostSetFrom([]*store.Host{trusted, pr, emu}, pools, byPool, at, ledger{
					overcommitPercent: 175, cpuOvercommitPercent: 200, startChargePercent: 75, book: b, machineLabel: "host", startCharges: charges})
				pl := hs.placeAvoiding(p, 1, nil)
				if len(pl) == 0 {
					continue
				}
				started++
				booked += b.start(p, typed[i], nil)
				peak += eventualPeaks[i]
				r := busyOn(fmt.Sprintf("r%d", i), p, trusted)
				r.CreatedAt = at
				r.ContainerStartedAt = &at
				r.MemoryBytes = 512 << 20
				byPool[p.ID] = append(byPool[p.ID], r)
				in.RunnerJobs[r.ID] = key("job", p)
				charges[r.ID] = pl[0].charge
			}
			t.Logf("%d starts, %d MiB booked, eventual peaks %d MiB", started, booked, peak)
			if started != tc.want {
				t.Fatalf("starts = %d, want %d", started, tc.want)
			}
			if !tc.account && (booked < 74*gb || booked > 76*gb || peak <= 42*gb) {
				t.Fatal("fixture no longer reproduces the unsafe account burst")
			}
		})
	}
}

func TestAnAccountBlockedOldJobDoesNotReserveOtherAgentsAgainstYoungerWork(t *testing.T) {
	for _, tc := range []struct{ current, size int64 }{{0, 40 * gb}, {35 * gb, 24 * gb}} {
		t.Run(fmt.Sprintf("current=%d/size=%d", tc.current, tc.size), func(t *testing.T) {
			big, small := limited("old", 2, tc.size), limited("young", 1, 8*gb)
			big.HostSelector = store.StringMap{"account": "trusted"}
			small.HostSelector = store.StringMap{"account": "pr"}
			trusted, pr := accountHost("trusted", 42*gb, tc.current), accountHost("pr", 42*gb, 0)
			trusted.Labels["account"], pr.Labels["account"] = "trusted", "pr"
			pr.Usage.AccountMemory[store.BackendDocker].Cgroup = "/user.slice/user-1001.slice"
			s := oldestFirstSnap([]*store.Pool{big, small}, nil, []*store.Job{queued("old", 10*time.Minute, "old"), queued("young", time.Minute, "young")}, []*store.Host{trusted, pr})
			s.Policy.MemoryOvercommitPercent = 175
			s.Policy.StartChargePercent = 75
			s.Policy.MachineLabel = "host"
			plan := Decide(s)
			if c := createsFor(plan, big.ID); len(c) != 0 {
				t.Fatalf("oversized old job started: %+v", c)
			}
			if c := createsFor(plan, small.ID); len(c) != 1 || c[0].HostID != pr.ID {
				t.Fatalf("younger job blocked: %+v, holds %+v", c, plan.Holds)
			}
			for _, h := range plan.Holds {
				if h.PoolID == big.ID {
					t.Fatalf("account-blocked old job still holds machine room: %+v", h)
				}
			}
			if reason := poolPlan(t, plan, big.ID).Reason; !strings.Contains(reason, "account") {
				t.Fatalf("reason omits account: %s", reason)
			}
		})
	}
}

func TestAccountAdmissionUsesTheMachineChecksHistoryAndStartChargeFloor(t *testing.T) {
	for _, tc := range []struct {
		name    string
		history bool
		need    int64
		want    int
	}{
		{"unknown jobs retain whole expected sizes", false, 0, 1},
		{"pool history permits two charges and one growth to limit", true, 0, 2},
		{"history need floors the charge", true, 16 * gb, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := limited("trusted", 1, 16*gb)
			h := accountHost("trusted", 36*gb, 0)
			var b *booker
			if tc.history {
				b = newBooker(BookingHistory, 25, &BookingInputs{PoolRuns: map[string][]store.JobPeak{p.ID: peaksOf(5, 4*gb)}}, nil, []*store.Pool{p}, nil)
			}
			hs := newHostSetFrom([]*store.Host{h}, []*store.Pool{p}, nil, now, ledger{overcommitPercent: 175, startChargePercent: 75, book: b})
			if tc.need > 0 {
				hs.need = &Requirement{MemoryMB: tc.need}
			}
			if got := len(hs.place(p, 3)); got != tc.want {
				t.Fatalf("starts = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestReducedAndRaisedSizesCannotBypassAccountAdmission(t *testing.T) {
	p := limited("trusted", 1, 16*gb)
	p.Resources.MinMemoryMB = 8 * gb
	h := accountHost("trusted", 18*gb, 0)
	hs := newHostSetFrom([]*store.Host{h}, []*store.Pool{p}, nil, now, ledger{overcommitPercent: 175, startChargePercent: 75})
	placements := hs.placeAvoiding(p, 1, nil)
	if len(placements) != 1 || placements[0].size == nil || placements[0].size.MemoryMB != 12*gb {
		t.Fatalf("reduced placement = %+v, want 12 GiB", placements)
	}
	// Asking again at the size the history raise would create must read the
	// account bound as well as the machine's booking and measurement.
	hs = newHostSetFrom([]*store.Host{h}, []*store.Pool{p}, nil, now, ledger{overcommitPercent: 175, startChargePercent: 75})
	if hs.memoryLeftAt(h, p, 16*gb) >= 16*gb {
		t.Fatal("raised size passed account bound")
	}
}

func TestEachBackendUsesItsOwnAccountButSharedCgroupsHaveOneBudget(t *testing.T) {
	for _, tc := range []struct {
		name    string
		process *store.AccountMemory
		want    bool
	}{
		{"process backend unmeasured", nil, true},
		{"different process cgroup", &store.AccountMemory{Cgroup: "/system.slice/agent.service", LimitMB: 32 * gb}, true},
		{"same limiting ancestor", &store.AccountMemory{Cgroup: "/user.slice/user-1002.slice", LimitMB: 32 * gb}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			docker, process := limited("container", 1, 16*gb), limited("process", 1, 16*gb)
			process.Backend = store.BackendProcess
			h := accountHost("a", 32*gb, 0)
			h.Backends = append(h.Backends, "process")
			if tc.process != nil {
				h.Usage.AccountMemory[store.BackendProcess] = tc.process
			}
			hs := newHostSetFrom([]*store.Host{h}, []*store.Pool{docker, process}, nil, now, ledger{overcommitPercent: 175, startChargePercent: 75})
			if len(hs.place(docker, 1)) != 1 {
				t.Fatal("first container should fit")
			}
			if got := len(hs.place(process, 1)) == 1; got != tc.want {
				t.Fatalf("process start = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestSeparateAccountsCannotJointlyExhaustAHigherSharedAncestor(t *testing.T) {
	for _, reportParent := range []bool{false, true} {
		t.Run(fmt.Sprintf("ancestor=%v", reportParent), func(t *testing.T) {
			p := limited("trusted", 1, 24*gb)
			a, b := accountHost("a", 42*gb, 0), accountHost("b", 42*gb, 0)
			b.Usage.AccountMemory[store.BackendDocker].Cgroup = "/user.slice/user-1003.slice"
			a.Capacity, b.Capacity = 1, 1
			if reportParent {
				for _, h := range []*store.Host{a, b} {
					h.Usage.AccountMemory[store.BackendDocker].Ancestors = []store.AccountMemory{{Cgroup: "/user.slice", LimitMB: 48 * gb}}
				}
			}
			hs := newHostSetFrom([]*store.Host{a, b}, []*store.Pool{p}, nil, now, ledger{overcommitPercent: 175, startChargePercent: 75, machineLabel: "host"})
			want := 2
			if reportParent {
				want = 1
			}
			if got := len(hs.place(p, 2)); got != want {
				t.Fatalf("starts = %d, want %d", got, want)
			}
			if reportParent && !strings.Contains(hs.why(p).what, "/user.slice") {
				t.Fatalf("reason omits limiting ancestor: %s", hs.why(p).what)
			}
		})
	}
}

func TestAccountPlacementReasonsStayTheSameWhenSeveralLimitsAreFull(t *testing.T) {
	p := limited("trusted", 1, 8*gb)
	h := accountHost("trusted", 42*gb, 42*gb)
	h.Usage.AccountMemory[store.BackendDocker].Ancestors = []store.AccountMemory{{Cgroup: "/user.slice", LimitMB: 48 * gb, CurrentMB: 48 * gb}}
	var first string
	for i := 0; i < 30; i++ {
		hs := newHostSetFrom([]*store.Host{h}, []*store.Pool{p}, nil, now, ledger{overcommitPercent: 175, startChargePercent: 75, machineLabel: "host"})
		got := hs.why(p).what
		if first == "" {
			first = got
		}
		if got != first {
			t.Fatalf("same snapshot changed reason from %q to %q", first, got)
		}
	}
}
