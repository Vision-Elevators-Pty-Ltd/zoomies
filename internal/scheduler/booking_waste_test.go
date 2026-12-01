package scheduler

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/eyupio/zoomies/internal/store"
)

// What 1 December 2026 showed the history ledger booking for more than any
// worst case, on ci-nl-01 (one 62 GB machine, two agents, 54.4 GB to give: a
// ceiling of 59.9 GB at 110% and 70.8 GB at 130%): a runner on a job another
// pool claimed, booked whole, and every runner with no job booked for the one
// heaviest job waiting.

// prPool and prBrowserPool are zoomies-pr and zoomies-pr-browser as the fleet
// labels them. Both carry ci-docker and sa-ci-pr, so GitHub hands a job that
// asks for those two to a runner of either, and the claim goes to the browser
// pool, whose labels it fits more closely.
func prPool() *store.Pool {
	p := limited("zoomies-pr", 8, 32*gb)
	p.Labels = store.NormalizeLabels([]string{"ci-docker", "linux", "sa-ci-pr", "self-hosted", "x64", "zoomies", "zoomies-linux-x64", "zoomies-pr"})
	p.MaxRunners = 20
	return p
}

func prBrowserPool() *store.Pool {
	p := browserPool()
	p.Labels = store.NormalizeLabels([]string{"ci-docker", "linux", "sa-ci-browser", "sa-ci-pr", "self-hosted", "x64", "zoomies"})
	return p
}

// prNodockerPool is zoomies-pr-nodocker: no ci-docker, so it is handed none of
// the jobs the two above share.
func prNodockerPool() *store.Pool {
	p := limited("zoomies-pr-nodocker", 8, 24*gb)
	p.Labels = store.NormalizeLabels([]string{"ci-nodocker-heavy", "ci-nodocker-light", "linux", "sa-ci-browser", "sa-ci-pr", "self-hosted", "x64", "zoomies"})
	p.MaxRunners = 20
	return p
}

// grantedPeaks is peaksOf for runs that each had a limit of grantMB.
func grantedPeaks(n int, grantMB int64, mbs ...int64) []store.JobPeak {
	out := peaksOf(n, mbs...)
	for i := range out {
		out[i].GrantedMemoryMB = grantMB
	}
	return out
}

// guardrailsRuns is draft-affected-guardrails as the fleet measured it: peaks
// of 4-8 GB on 32 GB runners, which books 8 GB x 1.25 = 10 GB.
func guardrailsRuns() []store.JobPeak { return grantedPeaks(20, 32*gb, 4*gb, 5*gb, 6*gb, 8*gb) }

// typecheckFigure is what draft-affected-typecheck booked on 1 December:
// 24 GB, from a ninetieth percentile of 19.2 GB.
const typecheckFigure = 24 * gb

func heavyTypecheckRuns() []store.JobPeak { return grantedPeaks(20, 32*gb, 19660) }

// waitingJob is a job of the ops_app pull-request workflow waiting with labels.
func waitingJob(name string, labels ...string) *store.Job {
	j := queued(name, time.Minute, labels...)
	j.Repo, j.Workflow = "Vision-Elevators-Pty-Ltd/ops_app", "PR"
	return j
}

// prLabels is what the pull-request jobs that either docker pool may be
// handed ask for.
var prLabels = []string{"ci-docker", "linux", "sa-ci-pr", "self-hosted", "x64"}

// demandOf is the waiting jobs filed under the pool that claims each, as
// Decide files them.
func demandOf(pools []*store.Pool, jobs ...*store.Job) map[string][]*store.Job {
	demand, _ := assign(sortedPools(pools), jobs, nil)
	return demand
}

// bookedBefore is what the ledger booked a runner before these two changes,
// restated from the rule it replaced so that a test can say what moved: the
// job's history under the runner's own pool and nothing else, and, with no
// job, the larger of the pool's figure and the heaviest job waiting that the
// pool had claimed. History raise is left out; no fixture here uses it.
func bookedBefore(b *booker, heaviest map[string]int64, p *store.Pool, h *store.Host, r *store.Runner) int64 {
	charge := RunnerCharge(p, h, r).MemoryMB
	if r.LentMemoryMB > 0 {
		return charge
	}
	var need int64
	if k, ok := b.runnerJobs[r.ID]; ok {
		k.PoolID = p.ID
		mb, known := b.job(k)
		if !known {
			return charge
		}
		need = mb
	} else {
		mb, known := b.unknown[p.ID]
		if !known {
			return charge
		}
		need = max(mb, heaviest[p.ID])
	}
	return min(max(need, r.MemoryBytes>>20), charge)
}

// heaviestClaimed is, by pool, the largest figure among the waiting jobs the
// pool claimed that its own history knows: what every runner of the pool with
// no job was booked for.
func heaviestClaimed(b *booker, demand map[string][]*store.Job) map[string]int64 {
	out := map[string]int64{}
	for id, jobs := range demand {
		for _, j := range jobs {
			if mb, known := b.job(store.JobUsageKey{Repo: j.Repo, Workflow: j.Workflow, JobName: j.JobName, PoolID: id}); known {
				out[id] = max(out[id], mb)
			}
		}
	}
	return out
}

// A runner that takes a job another pool claimed is booked at that job's
// history, read from where it is filed, and whole only where the job is known
// nowhere. Its own pool's history still comes first.
func TestARunnerOnAnotherPoolsJobIsBookedAtThatJobsHistory(t *testing.T) {
	pr, browser, small := prPool(), prBrowserPool(), limited("zoomies-ops-sa", 6, 8*gb)
	untyped := testPool("zoomies-share", "zoomies-share")
	// Two docker-in-docker pools, as the fleet's docker pools are.
	pair, otherPair := limited("zoomies-pair", 8, 32*gb), limited("zoomies-other-pair", 8, 32*gb)
	pair.DockerMode, otherPair.DockerMode = store.DockerDinD, store.DockerDinD
	h := nlAgent("ci-nl-01-pr", "", 55*gb)
	const job = "draft-affected-guardrails"
	const whole = int64(-1)
	for _, tc := range []struct {
		name    string
		pool    *store.Pool
		history map[store.JobUsageKey][]store.JobPeak
		runner  func(r *store.Runner)
		want    int64
		basis   string
	}{
		{name: "filed under the pool that claimed it",
			history: map[store.JobUsageKey][]store.JobPeak{key(job, browser): guardrailsRuns()},
			want:    10 * gb, basis: basisJob},
		{name: "its own pool's history comes first, whatever another says",
			history: map[store.JobUsageKey][]store.JobPeak{key(job, pr): peaksOf(20, 4*gb), key(job, browser): grantedPeaks(20, 32*gb, 16*gb)},
			want:    5 * gb, basis: basisJob},
		{name: "its own pool's history is too short, so another's says",
			history: map[store.JobUsageKey][]store.JobPeak{key(job, pr): peaksOf(4, 2*gb), key(job, browser): guardrailsRuns()},
			want:    10 * gb, basis: basisJob},
		{name: "unknown everywhere books it whole",
			history: nil, want: whole, basis: basisTyped},
		{name: "four runs elsewhere are too few",
			history: map[store.JobUsageKey][]store.JobPeak{key(job, browser): grantedPeaks(4, 32*gb, 4*gb)},
			want:    whole, basis: basisTyped},
		{name: "runs held to a smaller limit say nothing of a 32 GB runner",
			history: map[store.JobUsageKey][]store.JobPeak{key(job, small): grantedPeaks(20, 8*gb, 4*gb)},
			want:    whole, basis: basisTyped},
		{name: "runs whose limit was not recorded say nothing either",
			history: map[store.JobUsageKey][]store.JobPeak{key(job, browser): peaksOf(20, 4*gb)},
			want:    whole, basis: basisTyped},
		{name: "only the runs granted at least its size are read",
			history: map[store.JobUsageKey][]store.JobPeak{key(job, small): append(grantedPeaks(15, 8*gb, 1*gb), grantedPeaks(6, 32*gb, 8*gb)...)},
			want:    10 * gb, basis: basisJob},
		{name: "a run killed under a smaller limit still counts, at half as much again",
			history: map[store.JobUsageKey][]store.JobPeak{key(job, small): append(grantedPeaks(20, 32*gb, 4*gb),
				store.JobPeak{MemoryMB: 9 * gb, OOMKilled: true, GrantedMemoryMB: 16 * gb})},
			want: 30 * gb, basis: basisJob},
		{name: "the larger figure where two other pools say",
			history: map[store.JobUsageKey][]store.JobPeak{key(job, browser): guardrailsRuns(), key(job, small): grantedPeaks(20, 32*gb, 16*gb)},
			want:    20 * gb, basis: basisJob},
		{name: "a pool with no typed size has nothing to hold another's runs to",
			pool:    untyped,
			history: map[store.JobUsageKey][]store.JobPeak{key(job, browser): guardrailsRuns()},
			want:    whole, basis: basisTyped},
		{name: "a docker-in-docker pool does not read a pool that measures no daemon",
			pool:    pair,
			history: map[store.JobUsageKey][]store.JobPeak{key(job, browser): guardrailsRuns()},
			want:    whole, basis: basisTyped},
		{name: "a docker-in-docker pool reads another's",
			pool:    pair,
			history: map[store.JobUsageKey][]store.JobPeak{key(job, otherPair): guardrailsRuns()},
			want:    10 * gb, basis: basisJob},
		{name: "a pool the pass no longer has is read only by a pool with no daemon",
			history: map[store.JobUsageKey][]store.JobPeak{key(job, limited("zoomies-gone", 8, 32*gb)): guardrailsRuns()},
			want:    10 * gb, basis: basisJob},
		{name: "lent memory books it whole, as on its own pool's job",
			history: map[store.JobUsageKey][]store.JobPeak{key(job, browser): guardrailsRuns()},
			runner:  func(r *store.Runner) { r.LentMemoryMB = 2 * gb },
			want:    whole, basis: basisTyped},
		{name: "never below what it is measured using",
			history: map[store.JobUsageKey][]store.JobPeak{key(job, browser): guardrailsRuns()},
			runner:  func(r *store.Runner) { r.MemoryBytes = 12 * gb << 20 },
			want:    12 * gb, basis: basisJob},
		{name: "a job heavier than the runner books it whole",
			history: map[store.JobUsageKey][]store.JobPeak{key(job, browser): grantedPeaks(20, 48*gb, 30*gb)},
			want:    whole, basis: basisTyped},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := tc.pool
			if p == nil {
				p = pr
			}
			r := busyOn("run_a", p, h)
			if tc.runner != nil {
				tc.runner(r)
			}
			// The job is named as the store names it: under the pool that claimed it.
			in := &BookingInputs{RunnerJobs: map[string]store.JobUsageKey{r.ID: key(job, browser)}}
			b := newBooker(BookingHistory, 25, in, tc.history, []*store.Pool{pr, browser, small, untyped, pair, otherPair}, nil)
			got, charge, basis := b.runner(p, h, r)
			want := tc.want
			if want == whole {
				want = charge
			}
			if got != want || basis != tc.basis {
				t.Fatalf("booked %d MB of %d from %s, want %d from %s", got, charge, basis, want, tc.basis)
			}
		})
	}
}

// The growth guard reads the same runs as the booking: a runner on another
// pool's job is expected to reach that job's ninetieth percentile, not its
// whole limit.
func TestTheGrowthGuardReadsAnotherPoolsHistoryAsTheBookingDoes(t *testing.T) {
	pr, browser := prPool(), prBrowserPool()
	h := nlAgent("ci-nl-01-pr", "", 55*gb)
	r := usingMB("run_a", pr, h, 2*gb)
	in := &BookingInputs{RunnerJobs: map[string]store.JobUsageKey{r.ID: key("draft-affected-guardrails", browser)}}
	history := map[store.JobUsageKey][]store.JobPeak{key("draft-affected-guardrails", browser): guardrailsRuns()}
	b := newBooker(BookingHistory, 25, in, history, []*store.Pool{pr, browser}, nil)
	if peak, limit := b.expected(pr, h, r); peak != 8*gb || limit != 32*gb {
		t.Fatalf("expected to peak at %d MB of %d, want the job's 8 GB of 32", peak, limit)
	}
	none := newBooker(BookingHistory, 25, in, nil, []*store.Pool{pr, browser}, nil)
	if peak, limit := none.expected(pr, h, r); peak != limit {
		t.Fatalf("with no history anywhere it is expected to peak at %d MB of %d, want its limit", peak, limit)
	}
}

// History raise is as it was: it reads a job's runs under the runner's own
// pool alone, so a runner on another pool's heavy job is not raised for it and
// is booked its whole size, never above it.
func TestARunnerIsNotRaisedForAnotherPoolsHistory(t *testing.T) {
	p, other := nodockerPool(), limited("zoomies-pr-nodocker", 8, 24*gb)
	h := trustedAgent("ci-nl-01-trusted", 40*gb)
	r := typecheckOn("run_tc", p, h)
	runs := typecheckRuns()
	for i := range runs {
		runs[i].GrantedMemoryMB = 24 * gb
	}
	history := map[store.JobUsageKey][]store.JobPeak{key("typecheck", other): runs}
	in := &BookingInputs{RunnerJobs: map[string]store.JobUsageKey{r.ID: key("typecheck", other)}}
	b := newBooker(BookingHistory, 25, in, history, []*store.Pool{p, other}, nil)
	b.raise = true
	if got, charge, basis := b.runner(p, h, r); got != charge || basis != basisTyped {
		t.Fatalf("on another pool's typecheck the runner books %d of %d (%s), want its size", got, charge, basis)
	}
}

// ciNL01 is ci-nl-01 with its two agents, measuring freeMB free.
func ciNL01(freeMB int64) (pr, trusted *store.Host) {
	pr = nlAgent("ci-nl-01-pr", "ci-nl-01", freeMB)
	trusted = nlAgent("ci-nl-01-trusted", "ci-nl-01", freeMB)
	trusted.Labels["pool"] = "trusted"
	return pr, trusted
}

// The machine as it stood on 1 December 2026: two zoomies-pr runners on
// ci-nl-01, each running draft-affected-guardrails, which the browser pool
// claims. Booked whole they were 64 GB against the machine's 59.9 GB ceiling,
// and the machine, using 4 GB, took nothing. Booked at the job's 10 GB they
// are 20 GB.
func TestTwoRunnersOnAnotherPoolsJobsNoLongerFillTheMachine(t *testing.T) {
	pr, browser := prPool(), prBrowserPool()
	pools := []*store.Pool{pr, browser}
	onPR, onTrusted := ciNL01(57 * gb)
	a, c := usingMB("pr_a", pr, onPR, 2*gb), usingMB("pr_b", pr, onPR, 2*gb)
	runners := map[string][]*store.Runner{pr.ID: {a, c}}
	guardrails := key("draft-affected-guardrails", browser)
	history := map[store.JobUsageKey][]store.JobPeak{guardrails: guardrailsRuns()}
	in := &BookingInputs{
		PoolRuns:   map[string][]store.JobPeak{browser.ID: grantedPeaks(100, 32*gb, 4*gb, 6*gb, 8*gb)},
		RunnerJobs: map[string]store.JobUsageKey{a.ID: guardrails, c.ID: guardrails},
	}
	b := newBooker(BookingHistory, 25, in, history, pools, nil)
	at := func(book *booker) *hostSet {
		return newHostSetFrom([]*store.Host{onPR, onTrusted}, pools, runners, now,
			ledger{overcommitPercent: 110, cpuOvercommitPercent: 200, startChargePercent: 100, machineLabel: "host", book: book})
	}
	ceiling := BookingMemoryMB(onPR, 110)
	if ceiling != 61318 {
		t.Fatalf("the machine's ceiling is %d MB, want 54.4 GB x 1.1 = 59.9 GB", ceiling)
	}
	// Before: no history under zoomies-pr, so each was booked its 32 GB.
	var before int64
	for _, r := range runners[pr.ID] {
		before += bookedBefore(b, nil, pr, onPR, r)
	}
	if before != 64*gb || before <= ceiling {
		t.Fatalf("the old rule booked the two %d MB, want 64 GB, past the %d MB ceiling", before, ceiling)
	}
	if got := at(nil).place(browser, 1); len(got) != 0 {
		t.Fatalf("booked whole, the machine took a browser runner on %v", got)
	}
	hs := at(b)
	hb := hs.bookings[onPR.ID]
	if hb.MachineBookedMemoryMB != 20*gb || hb.MachineTypedMemoryMB != 64*gb || hb.ByHistory != 2 {
		t.Fatalf("the machine books %d MB of %d typed, %d by history; want 20 GB of 64, both by history", hb.MachineBookedMemoryMB, hb.MachineTypedMemoryMB, hb.ByHistory)
	}
	if hs.bookedMemory[onPR.ID] != ceiling-20*gb || hs.bookedMemory[onTrusted.ID] != ceiling-20*gb {
		t.Fatalf("the agents have %d and %d MB of the ceiling left, want %d on both", hs.bookedMemory[onPR.ID], hs.bookedMemory[onTrusted.ID], ceiling-20*gb)
	}
	if got := hs.place(browser, 1); len(got) != 1 {
		t.Fatal("booked at their job's history, the machine still took no browser runner")
	}
}

// The same machine through Decide: the plan's booking says 20 GB, and the
// browser job waiting is given a runner there.
func TestDecideBooksARunnerOnAnotherPoolsJobAtItsHistory(t *testing.T) {
	pr, browser := prPool(), prBrowserPool()
	pr.HostSelector, browser.HostSelector = store.StringMap{}, store.StringMap{}
	onPR, onTrusted := ciNL01(57 * gb)
	a, c := usingMB("pr_a", pr, onPR, 2*gb), usingMB("pr_b", pr, onPR, 2*gb)
	guardrails := key("draft-affected-guardrails", browser)
	j := waitingJob("visual-shard (1/3)", append(slices.Clone(prLabels), "sa-ci-browser")...)
	s := snap([]*store.Pool{pr, browser}, []*store.Runner{a, c}, []*store.Job{j}, []*store.Host{onPR, onTrusted})
	s.Policy.MemoryOvercommitPercent, s.Policy.StartChargePercent, s.Policy.CPUOvercommitPercent = 110, 100, 200
	s.Policy.MemoryBooking, s.Policy.MemoryBookingHeadroomPercent, s.Policy.MachineLabel = BookingHistory, 25, "host"
	s.JobHistory = map[store.JobUsageKey][]store.JobPeak{guardrails: guardrailsRuns()}
	s.Booking = &BookingInputs{
		PoolRuns:   map[string][]store.JobPeak{browser.ID: grantedPeaks(100, 32*gb, 4*gb, 6*gb, 8*gb)},
		RunnerJobs: map[string]store.JobUsageKey{a.ID: guardrails, c.ID: guardrails},
	}
	s.RunnersWithAJob = map[string]bool{a.ID: true, c.ID: true}
	plan := Decide(s)
	if hb := plan.Bookings[onPR.ID]; hb == nil || hb.MachineBookedMemoryMB != 20*gb {
		t.Fatalf("the plan books the machine %+v, want 20 GB", hb)
	}
	creates := actionsOf(plan.Actions, ActionCreate)
	if len(creates) != 1 || creates[0].PoolID != browser.ID {
		t.Fatalf("the waiting browser job was given %+v, want one runner of its pool", creates)
	}
}

// The runners of a pool on one machine with no job yet are booked for the
// heaviest jobs waiting in turn, one job to one runner, oldest runner first,
// and at the pool's own figure past the last of them.
func TestRunnersWithNoJobAreBookedForTheWaitingJobsInTurn(t *testing.T) {
	const poolFigure, light = 5 * gb, 2560 // 4 GB x 1.25; a lint job's 2 GB x 1.25
	typecheck := func() *store.Job { return waitingJob("draft-affected-typecheck", prLabels...) }
	lint := func() *store.Job { return waitingJob("draft-affected-lint-web", prLabels...) }
	fresh := func() *store.Job { return waitingJob("a-job-with-no-history", prLabels...) }
	medium := func() *store.Job { return waitingJob("visual-build", prLabels...) }
	many := func(n int, j func() *store.Job) []*store.Job {
		out := make([]*store.Job, n)
		for i := range out {
			out[i] = j()
		}
		return out
	}
	for _, tc := range []struct {
		name    string
		waiting []*store.Job
		runners int
		runner  func(i int, r *store.Runner)
		noPool  bool
		want    []int64 // oldest runner first; -1 is its whole size
	}{
		{name: "nothing waiting: the pool's own figure", runners: 3, want: []int64{poolFigure, poolFigure, poolFigure}},
		{name: "one heavy job among fifty light ones books one runner for it",
			waiting: append(many(50, lint), typecheck()), runners: 3, want: []int64{typecheckFigure, poolFigure, poolFigure}},
		{name: "two heavy jobs book two", waiting: append(many(2, typecheck), many(5, lint)...), runners: 3,
			want: []int64{typecheckFigure, typecheckFigure, poolFigure}},
		{name: "as many heavy jobs as runners book every one, as before", waiting: many(3, typecheck), runners: 3,
			want: []int64{typecheckFigure, typecheckFigure, typecheckFigure}},
		{name: "heavier first, whatever order they queued in", waiting: []*store.Job{lint(), medium(), typecheck()}, runners: 4,
			want: []int64{typecheckFigure, 15 * gb, poolFigure, poolFigure}},
		{name: "a job with too little history is left to the pool's figure, as before",
			waiting: []*store.Job{fresh(), fresh(), typecheck()}, runners: 2, want: []int64{typecheckFigure, poolFigure}},
		{name: "a runner lent memory is booked whole and takes no job's figure from the rest",
			waiting: []*store.Job{typecheck()}, runners: 3,
			runner: func(i int, r *store.Runner) {
				if i == 0 {
					r.LentMemoryMB = gb
				}
			},
			want: []int64{-1, typecheckFigure, poolFigure}},
		{name: "never below what a runner is measured using",
			waiting: []*store.Job{typecheck()}, runners: 2,
			runner: func(i int, r *store.Runner) {
				if i == 1 {
					r.MemoryBytes = 9 * gb << 20
				}
			},
			want: []int64{typecheckFigure, 9 * gb}},
		{name: "a pool with too little history of its own books every one whole, as before",
			waiting: []*store.Job{typecheck()}, runners: 2, noPool: true, want: []int64{-1, -1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := prBrowserPool()
			pools := []*store.Pool{p}
			h, _ := ciNL01(57 * gb)
			var rs []*store.Runner
			for i := range tc.runners {
				// Created a minute apart, the first the oldest; listed newest first,
				// so the order the store hands them over in is not what ranks them.
				r := idleOn("idle_"+string(rune('a'+i)), p, h, 100)
				r.CreatedAt = now.Add(-time.Hour + time.Duration(i)*time.Minute)
				if tc.runner != nil {
					tc.runner(i, r)
				}
				rs = append([]*store.Runner{r}, rs...)
			}
			history := map[store.JobUsageKey][]store.JobPeak{
				key("draft-affected-typecheck", p): heavyTypecheckRuns(),
				key("draft-affected-lint-web", p):  peaksOf(20, 2*gb),
				key("visual-build", p):             peaksOf(20, 12*gb),
				key("a-job-with-no-history", p):    peaksOf(3, 30*gb),
			}
			in := &BookingInputs{PoolRuns: map[string][]store.JobPeak{p.ID: peaksOf(100, 4*gb)}}
			if tc.noPool {
				in.PoolRuns = nil
			}
			b := newBooker(BookingHistory, 25, in, history, pools, demandOf(pools, tc.waiting...))
			byID := map[string]*store.Host{h.ID: h}
			ranks, counts := unassignedRanks(byID, pools, map[string][]*store.Runner{p.ID: rs}, b, "host")
			slices.Reverse(rs) // oldest first again
			var ranked int
			for i, r := range rs {
				got, charge, _ := b.runnerAt(p, h, r, ranks[r.ID])
				want := tc.want[i]
				if want < 0 {
					want = charge
				}
				if got != want {
					t.Errorf("runner %d (rank %d) books %d MB, want %d", i, ranks[r.ID], got, want)
				}
				if b.ranked(r) {
					ranked++
				}
			}
			if got := counts[slotOf(h, "host", p.ID)]; got != ranked {
				t.Errorf("the machine counts %d runners with no job, want %d", got, ranked)
			}
		})
	}
}

// 1 December 2026 again: one draft-affected-typecheck and fifty light jobs
// waiting, three idle browser runners on ci-nl-01 at 130% (a 70.8 GB ceiling).
// Every one booked for the typecheck is 72 GB, past it, and a fourth runner is
// refused; booked one job to one runner they are 34 GB, and the next start
// books the pool's 5 GB.
func TestOneHeavyJobWaitingNoLongerBooksEveryIdleRunnerForIt(t *testing.T) {
	p := prBrowserPool()
	pools := []*store.Pool{p}
	onPR, onTrusted := ciNL01(57 * gb)
	var rs []*store.Runner
	for i := range 3 {
		rs = append(rs, idleOn("idle_"+string(rune('a'+i)), p, onPR, 100))
	}
	waiting := []*store.Job{waitingJob("draft-affected-typecheck", prLabels...)}
	for range 50 {
		waiting = append(waiting, waitingJob("draft-affected-lint-web", prLabels...))
	}
	history := map[store.JobUsageKey][]store.JobPeak{
		key("draft-affected-typecheck", p): heavyTypecheckRuns(),
		key("draft-affected-lint-web", p):  peaksOf(20, 2*gb),
	}
	in := &BookingInputs{PoolRuns: map[string][]store.JobPeak{p.ID: peaksOf(100, 4*gb)}}
	demand := demandOf(pools, waiting...)
	b := newBooker(BookingHistory, 25, in, history, pools, demand)
	ceiling := BookingMemoryMB(onPR, 130)

	var before int64
	for _, r := range rs {
		before += bookedBefore(b, heaviestClaimed(b, demand), p, onPR, r)
	}
	if before != 3*typecheckFigure || before+typecheckFigure <= ceiling {
		t.Fatalf("the old rule booked the three %d MB and a start 24 GB more, which must pass the %d MB ceiling", before, ceiling)
	}

	hs := newHostSetFrom([]*store.Host{onPR, onTrusted}, pools, map[string][]*store.Runner{p.ID: rs}, now,
		ledger{overcommitPercent: 130, cpuOvercommitPercent: 200, startChargePercent: 100, machineLabel: "host", book: b})
	booked := typecheckFigure + 2*5*gb
	if hb := hs.bookings[onPR.ID]; hb.MachineBookedMemoryMB != booked {
		t.Fatalf("the machine books the three %d MB, want 24 + 5 + 5 GB", hb.MachineBookedMemoryMB)
	}
	// The typecheck is covered by the oldest idle runner, so a start books
	// what is left: the pool's own 5 GB, on either agent of the machine.
	for _, h := range []*store.Host{onPR, onTrusted} {
		if got := hs.bookStart(p, h, 32*gb, nil); got != 5*gb {
			t.Fatalf("a start on %s books %d MB, want the pool's 5 GB", h.Name, got)
		}
	}
	// The measurement admits one 32 GB start at a start charge of 100; the
	// booking, which refused it, no longer does.
	if got := hs.place(p, 5); len(got) != 1 {
		t.Fatalf("placed %d, want the one start the machine's 51 GB measured free admits", len(got))
	}
	if left := hs.bookedMemory[onPR.ID]; left != ceiling-booked-5*gb {
		t.Fatalf("after the start the machine has %d MB of its ceiling left, want %d", left, ceiling-booked-5*gb)
	}
}

// The ranks are a machine's own: one heavy job waiting may land on any machine
// with a runner free, so every machine books one of its runners for it. Agents
// of one machine are counted together.
func TestEveryMachineBooksItsOwnRunnersForTheHeaviestJobs(t *testing.T) {
	p := prBrowserPool()
	p.HostSelector = store.StringMap{}
	pools := []*store.Pool{p}
	a1, a2 := ciNL01(57 * gb)
	b1 := nlAgent("ci-nl-02-pilot", "ci-nl-02", 57*gb)
	alone := nlAgent("ci-ws-01", "", 57*gb)
	hosts := []*store.Host{a1, a2, b1, alone}
	var rs []*store.Runner
	for i, h := range []*store.Host{a1, a2, a2, b1, b1, alone, alone} {
		r := idleOn("idle_"+string(rune('a'+i)), p, h, 100)
		r.CreatedAt = now.Add(-time.Hour + time.Duration(i)*time.Minute)
		rs = append(rs, r)
	}
	history := map[store.JobUsageKey][]store.JobPeak{key("draft-affected-typecheck", p): heavyTypecheckRuns()}
	in := &BookingInputs{PoolRuns: map[string][]store.JobPeak{p.ID: peaksOf(100, 4*gb)}}
	b := newBooker(BookingHistory, 25, in, history, pools, demandOf(pools, waitingJob("draft-affected-typecheck", prLabels...)))
	hs := newHostSetFrom(hosts, pools, map[string][]*store.Runner{p.ID: rs}, now,
		ledger{overcommitPercent: 130, cpuOvercommitPercent: 200, startChargePercent: 100, machineLabel: "host", book: b})
	for _, tc := range []struct {
		host *store.Host
		want int64
	}{
		{a1, typecheckFigure + 2*5*gb}, // three runners on ci-nl-01's two agents: one for the typecheck
		{b1, typecheckFigure + 5*gb},
		{alone, typecheckFigure + 5*gb},
	} {
		if got := hs.bookings[tc.host.ID].MachineBookedMemoryMB; got != tc.want {
			t.Errorf("%s's machine books %d MB, want %d", tc.host.Name, got, tc.want)
		}
	}
	// On ci-nl-01 the oldest runner is the one on the pull-request agent.
	if got := hs.bookings[a1.ID].BookedMemoryMB; got != typecheckFigure {
		t.Errorf("the agent with the machine's oldest idle runner books %d MB, want the typecheck's 24 GB", got)
	}
}

// What a start is booked at is what the next pass books the runner it became
// at, so the machine's ledger does not move between a pass that places and
// the pass that finds the runners there.
func TestTheLedgerDoesNotMoveBetweenThePassThatPlacesAndTheNext(t *testing.T) {
	p := prBrowserPool()
	p.HostSelector = store.StringMap{}
	pools := []*store.Pool{p}
	onPR, onTrusted := ciNL01(57 * gb)
	hosts := []*store.Host{onPR, onTrusted}
	old := idleOn("idle_a", p, onPR, 100)
	waiting := []*store.Job{waitingJob("draft-affected-typecheck", prLabels...), waitingJob("draft-affected-typecheck", prLabels...),
		waitingJob("visual-build", prLabels...), waitingJob("draft-affected-lint-web", prLabels...)}
	history := map[store.JobUsageKey][]store.JobPeak{
		key("draft-affected-typecheck", p): heavyTypecheckRuns(),
		key("visual-build", p):             peaksOf(20, 12*gb),
		key("draft-affected-lint-web", p):  peaksOf(20, 2*gb),
	}
	in := &BookingInputs{PoolRuns: map[string][]store.JobPeak{p.ID: peaksOf(100, 4*gb)}}
	b := newBooker(BookingHistory, 25, in, history, pools, demandOf(pools, waiting...))
	pass := func(rs []*store.Runner) *hostSet {
		// A start charge of 10 lets the measurement admit several starts, so
		// that it is the booking this test reads.
		return newHostSetFrom(hosts, pools, map[string][]*store.Runner{p.ID: rs}, now,
			ledger{overcommitPercent: 300, cpuOvercommitPercent: 400, startChargePercent: 10, machineLabel: "host", book: b})
	}
	first := pass([]*store.Runner{old})
	placed := first.placeAvoiding(p, 4, nil)
	if len(placed) != 4 {
		t.Fatalf("placed %d of 4", len(placed))
	}
	// One typecheck is the idle runner's; the starts book the other, the
	// visual build's 15 GB, then the pool's 5 GB twice (the lint job's 2.5 GB
	// is below it).
	ceiling := BookingMemoryMB(onPR, 300)
	if want := ceiling - (2*typecheckFigure + 15*gb + 2*5*gb); first.bookedMemory[onPR.ID] != want {
		t.Fatalf("after placing, %d MB of the ceiling is left, want %d", first.bookedMemory[onPR.ID], want)
	}
	rs := []*store.Runner{old}
	for i, pl := range placed {
		r := testRunner("new_"+string(rune('a'+i)), p, store.RunnerProvisioning, 0)
		r.HostID = pl.hostID
		// Created in one pass, in the order they were placed.
		r.CreatedAt = now.Add(time.Duration(i) * time.Millisecond)
		rs = append(rs, r)
	}
	next := pass(rs)
	for _, h := range hosts {
		if next.bookedMemory[h.ID] != first.bookedMemory[h.ID] {
			t.Fatalf("%s: the next pass starts from %d MB of the ceiling left, the pass that placed ended on %d",
				h.Name, next.bookedMemory[h.ID], first.bookedMemory[h.ID])
		}
	}
	// And when GitHub hands the oldest runner the lint job, the typecheck it
	// was booked for is still covered by the runner behind it: the ledger
	// falls only by the difference the lint job makes, never rises.
	in2 := &BookingInputs{PoolRuns: in.PoolRuns, RunnerJobs: map[string]store.JobUsageKey{old.ID: key("draft-affected-lint-web", p)}}
	b2 := newBooker(BookingHistory, 25, in2, history, pools, demandOf(pools, waiting[:3]...))
	after := newHostSetFrom(hosts, pools, map[string][]*store.Runner{p.ID: rs}, now,
		ledger{overcommitPercent: 300, cpuOvercommitPercent: 400, startChargePercent: 10, machineLabel: "host", book: b2})
	if got, want := after.bookedMemory[onPR.ID], ceiling-(2560+2*typecheckFigure+15*gb+5*gb); got != want {
		t.Fatalf("once the oldest runner took the lint job, %d MB of the ceiling is left, want %d", got, want)
	}
}

// A runner is booked for the jobs it could be handed, not only those its pool
// claimed: a typecheck the browser pool claims may land on an idle zoomies-pr
// runner, so that runner is booked for it too. A pool whose labels do not
// satisfy the job, or that belongs to another installation, is not.
func TestARunnerIsBookedForAnotherPoolsWaitingJobItCouldBeHanded(t *testing.T) {
	pr, browser, nodocker := prPool(), prBrowserPool(), prNodockerPool()
	foreign := prPool()
	foreign.ID, foreign.Name, foreign.InstallationID = "pool_foreign", "foreign", "ins_other"
	pools := []*store.Pool{pr, browser, nodocker, foreign}
	history := map[store.JobUsageKey][]store.JobPeak{key("draft-affected-typecheck", browser): heavyTypecheckRuns()}
	in := &BookingInputs{PoolRuns: map[string][]store.JobPeak{}}
	for _, p := range pools {
		in.PoolRuns[p.ID] = peaksOf(100, 1*gb)
	}
	typecheck := waitingJob("draft-affected-typecheck", prLabels...)
	demand := demandOf(pools, typecheck)
	if len(demand[browser.ID]) != 1 {
		t.Fatalf("the typecheck is claimed by %v, want the browser pool", demand)
	}
	b := newBooker(BookingHistory, 25, in, history, pools, demand)
	for _, tc := range []struct {
		pool *store.Pool
		want int64
	}{
		{browser, typecheckFigure},
		{pr, typecheckFigure}, // read from the browser pool's runs, which had its 32 GB
		{nodocker, 1280},      // no ci-docker: GitHub never offers it the job
		{foreign, 1280},       // another installation's runners are not offered it either
	} {
		if got := b.start(tc.pool, tc.pool.Resources.MemoryMB, nil, 0); got != tc.want {
			t.Errorf("a %s runner with no job books %d MB, want %d", tc.pool.Name, got, tc.want)
		}
		if got := b.start(tc.pool, tc.pool.Resources.MemoryMB, nil, 1); got != 1280 {
			t.Errorf("the second %s runner books %d MB, want the pool's own 1.25 GB: one job, one runner", tc.pool.Name, got)
		}
	}
}

// The bound, checked the long way. For a machine of overlapping pools with
// runners that have no job and jobs waiting, every way GitHub could hand
// waiting jobs to those runners (any job to any runner whose labels satisfy
// it, one each, some left idle) leaves the machine booked for no more than it
// was booked before the hand-out. The ledger never rises because a waiting job
// landed somewhere: what the runners with no job are booked for is the worst
// they can be handed.
func TestNoHandOutOfTheWaitingJobsBooksTheMachineForMore(t *testing.T) {
	pr, browser, nodocker := prPool(), prBrowserPool(), prNodockerPool()
	pools := []*store.Pool{pr, browser, nodocker}
	onPR, onTrusted := ciNL01(57 * gb)
	hosts := []*store.Host{onPR, onTrusted}
	kinds := [][]string{
		prLabels, // either docker pool
		append(slices.Clone(prLabels), "sa-ci-browser"),                            // the browser pool alone
		{"ci-nodocker-heavy", "linux", "sa-ci-browser", "sa-ci-pr", "self-hosted"}, // the nodocker pool alone
		{"linux", "sa-ci-pr", "self-hosted", "x64"},                                // all three
		{"zoomies-pr"}, // zoomies-pr alone
	}
	rng := rand.New(rand.NewPCG(20261201, 8))
	total := func(b *booker, runners map[string][]*store.Runner) int64 {
		totals, _ := bookingTotals(hosts, pools, runners, b, nil, 100, nil, "host")
		var sum int64
		for _, hb := range totals {
			sum += hb.BookedMemoryMB
		}
		return sum
	}
	for scenario := range 150 {
		in := &BookingInputs{PoolRuns: map[string][]store.JobPeak{}}
		for _, p := range pools {
			in.PoolRuns[p.ID] = peaksOf(100, int64(1+rng.IntN(6))*gb)
		}
		history := map[store.JobUsageKey][]store.JobPeak{}
		var waiting []*store.Job
		for i := range 1 + rng.IntN(4) {
			j := waitingJob("job-"+string(rune('a'+i)), kinds[rng.IntN(len(kinds))]...)
			j.ID = j.JobName
			waiting = append(waiting, j)
		}
		// Each job's runs are filed under the pool that claims it, at 32 GB.
		for id, jobs := range demandOf(pools, waiting...) {
			for _, j := range jobs {
				history[store.JobUsageKey{Repo: j.Repo, Workflow: j.Workflow, JobName: j.JobName, PoolID: id}] =
					grantedPeaks(20, 32*gb, int64(1+rng.IntN(26))*gb)
			}
		}
		runners := map[string][]*store.Runner{}
		var all []*store.Runner
		for i := range 1 + rng.IntN(4) {
			p := pools[rng.IntN(len(pools))]
			r := idleOn("idle_"+string(rune('a'+i)), p, hosts[rng.IntN(2)], 100)
			r.CreatedAt = now.Add(-time.Duration(rng.IntN(600)) * time.Second)
			runners[p.ID] = append(runners[p.ID], r)
			all = append(all, r)
		}
		poolOf := func(r *store.Runner) *store.Pool {
			return pools[slices.IndexFunc(pools, func(p *store.Pool) bool { return p.ID == r.PoolID })]
		}
		before := total(newBooker(BookingHistory, 25, in, history, pools, demandOf(pools, waiting...)), runners)

		// Every hand-out: runner i takes job taken[i], or none (-1).
		taken := make([]int, len(all))
		var try func(i int)
		try = func(i int) {
			if i < len(all) {
				taken[i] = -1
				try(i + 1)
				for n, j := range waiting {
					p := poolOf(all[i])
					if slices.Contains(taken[:i], n) || !poolTakes(p, store.NormalizeLabels(p.Labels), labelsOf(store.NormalizeLabels(j.Labels))) {
						continue
					}
					taken[i] = n
					try(i + 1)
				}
				return
			}
			handed := &BookingInputs{PoolRuns: in.PoolRuns, RunnerJobs: map[string]store.JobUsageKey{}}
			var left []*store.Job
			for n, j := range waiting {
				if at := slices.Index(taken, n); at >= 0 {
					handed.RunnerJobs[all[at].ID] = store.JobUsageKey{Repo: j.Repo, Workflow: j.Workflow, JobName: j.JobName, PoolID: j.PoolID}
				} else {
					left = append(left, j)
				}
			}
			if after := total(newBooker(BookingHistory, 25, handed, history, pools, demandOf(pools, left...)), runners); after > before {
				t.Fatalf("scenario %d, hand-out %v: the machine is booked %d MB after it and was booked %d before", scenario, taken, after, before)
			}
		}
		try(0)
	}
}

// runsBooking is twenty runs of a job that history books at figureMB, a
// multiple of the 64 MB step: peaks of four fifths of it, and a fourth more.
func runsBooking(figureMB int64) []store.JobPeak { return peaksOf(20, figureMB*4/5) }

// A night memory really ran out, replayed. ci-nl-02 at 00:44:32 UTC on
// 27 November 2026, four minutes before it nearly locked up (the root cause
// record's 00:48), as the controller's database has it: ten runners that went
// on to peak at 62.6 GB between them on a machine with 54.4 GB to give, and an
// image-build start being decided. The figures are that instant's own.
//
// Nine of the ten are booked exactly as they were. The tenth, an image-build
// runner on a job zoomies-ops-sa had claimed, was booked its whole 16 GB and
// is now booked that job's 3.6 GB. The ledger falls from 94.2 to 81.75 GB,
// still above what the runners went on to use, and still far above the 70.8 GB
// ceiling of today's 130%: the start is refused as it would have been. At no
// ceiling does the new ledger admit it where the old one refused.
func TestOnTheNightMemoryRanOutTheLedgerStillRefusesTheStart(t *testing.T) {
	trusted, trustedNodocker := limited("zoomies-trusted", 6, 24*gb), nodockerPool()
	pr, nodocker := prPool(), prNodockerPool()
	imageBuild, opsSA := imageBuildPool(), limited("zoomies-ops-sa", 6, 8*gb)
	pools := []*store.Pool{trusted, trustedNodocker, pr, nodocker, imageBuild, opsSA}
	onPilot := nlAgent("ci-nl-02-pilot", "ci-nl-02", 23718)
	onTrusted := nlAgent("ci-nl-02-trusted", "ci-nl-02", 23718)
	hosts := []*store.Host{onPilot, onTrusted}

	runners := map[string][]*store.Runner{}
	in := &BookingInputs{RunnerJobs: map[string]store.JobUsageKey{}, PoolRuns: map[string][]store.JobPeak{
		pr.ID:         peaksOf(100, 1*gb),             // books 1.25 GB
		nodocker.ID:   runsBooking(6016),              // the pool's own figure
		imageBuild.ID: peaksOf(100, 11776*4/5),        // what an image-build start books
		trusted.ID:    peaksOf(100, 6*gb, 7*gb, 8*gb), // not read: every trusted runner has a job
	}}
	history := map[store.JobUsageKey][]store.JobPeak{}
	var realised int64
	add := func(p *store.Pool, h *store.Host, job string, claimedBy *store.Pool, figureMB, wentOnToPeakMB int64) {
		id := "run_" + string(rune('a'+len(in.RunnerJobs)+len(runners[pr.ID])+len(runners[nodocker.ID])))
		realised += wentOnToPeakMB
		if job == "" {
			runners[p.ID] = append(runners[p.ID], idleOn(id, p, h, 0))
			return
		}
		runners[p.ID] = append(runners[p.ID], busyOn(id, p, h))
		in.RunnerJobs[id] = key(job, claimedBy)
		runs := runsBooking(figureMB)
		for i := range runs {
			// Every run was on a runner of the size this one has.
			runs[i].GrantedMemoryMB = p.Resources.MemoryMB
		}
		history[key(job, claimedBy)] = runs
	}
	add(nodocker, onPilot, "", nil, 0, 202) // idle; took auto-request-development-preview later
	add(pr, onPilot, "", nil, 0, 5603)      // idle; took draft-affected-test-web later
	add(trusted, onTrusted, "visual-shard (3/6)", trusted, 8448, 8185)
	add(trusted, onTrusted, "visual-shard (2/6)", trusted, 8832, 6238)
	add(trusted, onTrusted, "visual-shard (4/6)", trusted, 9216, 7351)
	add(trusted, onTrusted, "visual-shard (5/6)", trusted, 8448, 6215)
	add(trusted, onTrusted, "visual-shard (6/6)", trusted, 9216, 6745)
	add(trusted, onTrusted, "visual-shard (1/6)", trusted, 9472, 7257)
	add(trustedNodocker, onTrusted, "lint-other", trustedNodocker, 19136, 14583)
	add(imageBuild, onTrusted, "Authenticated write/read and remote hit", opsSA, 3648, 1759)

	b := newBooker(BookingHistory, 25, in, history, pools, nil)
	var before int64
	for _, p := range pools {
		for _, r := range runners[p.ID] {
			h := onTrusted
			if r.HostID == onPilot.ID {
				h = onPilot
			}
			before += bookedBefore(b, nil, p, h, r)
		}
	}
	const wantBefore, wantAfter, wentOnToPeak = 96448, 83712, 64138
	if before != wantBefore || realised != wentOnToPeak {
		t.Fatalf("the fixture books %d MB by the old rule for runners that peaked at %d; that night had %d and %d", before, realised, wantBefore, wentOnToPeak)
	}
	var after int64
	for _, percent := range []int{110, 130, 150, 200} {
		hs := newHostSetFrom(hosts, pools, runners, now,
			ledger{overcommitPercent: percent, cpuOvercommitPercent: 200, startChargePercent: 100, machineLabel: "host", book: b})
		hb := hs.bookings[onTrusted.ID]
		after = hb.MachineBookedMemoryMB
		if after != wantAfter {
			t.Fatalf("at %d%% the machine books %d MB, want %d: only the image-build runner on the ops job moves", percent, after, wantAfter)
		}
		start := hs.bookStart(imageBuild, onTrusted, 16*gb, nil)
		if start != 11776 {
			t.Fatalf("an image-build start books %d MB, want its pool's 11.5 GB as before", start)
		}
		ceiling := hb.MachineCeilingMB
		admitsNow := hs.memoryLeft(onTrusted, imageBuild) >= 16*gb
		if admitsNow != (after+start <= ceiling) {
			t.Fatalf("at %d%% the pass admits the start (%v) against %d + %d MB of %d", percent, admitsNow, after, start, ceiling)
		}
		if admittedBefore := before+start <= ceiling; admitsNow && !admittedBefore {
			t.Fatalf("at %d%% the new ledger admits a start the old one refused, on a machine about to run out", percent)
		}
		if percent == 130 && admitsNow {
			t.Fatalf("at today's 130%% (%d MB) the start is admitted with %d MB booked", ceiling, after)
		}
	}
	// It is still a bound: more than the runners went on to use, which was
	// itself more than the machine has.
	if after < wentOnToPeak || wentOnToPeak <= onTrusted.Allocatable().MemoryMB {
		t.Fatalf("the ledger books %d MB for runners that went on to peak at %d on a machine with %d", after, wentOnToPeak, onTrusted.Allocatable().MemoryMB)
	}
}
