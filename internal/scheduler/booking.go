package scheduler

import (
	"cmp"
	"math"
	"slices"
	"time"

	"github.com/eyupio/zoomies/internal/store"
)

// ElasticMemoryFeature is agent.FeatureElasticMemory, the word an agent's host
// row carries when it can lend memory. It is written out because this package
// imports no agent code; a test holds the two equal.
const ElasticMemoryFeature = "elastic-memory"

// The modes of scheduler.memory_booking.
const (
	// BookingHistory books a runner in the overcommitted memory ledger at what
	// its job is known to use: the ninetieth percentile of the job's recent
	// peaks with a headroom on top, or, before its job is known, the larger of
	// its pool's figure and that of one of the heaviest jobs waiting that it
	// could be handed (booker.unassigned). Never above the runner's size, and
	// the size itself wherever too little is known.
	BookingHistory = "history"
	// BookingTyped books every runner at its whole size, as the fleet always did.
	BookingTyped = "typed"
)

// BookingModes is every value scheduler.memory_booking takes.
var BookingModes = []string{BookingHistory, BookingTyped}

// The modes of scheduler.memory_admission: what decides whether a host in the
// overcommitted ledger (memory overcommit above 100, a fresh sample) has
// memory for one more runner.
const (
	// AdmissionMeasured admits a start on the machine's measured free memory:
	// its sampled available memory, less the starts that sample cannot contain
	// yet, the reserve and the growth guard (HostBooking.GrowthReserveMB), must
	// cover the start's charge. The guard is what every runner on the machine,
	// the start included, may still grow by to what its job typically uses
	// (the ninetieth percentile of the job's peaks; before a job is known, the
	// median of its pool's), plus the most any one of them may grow past that
	// to its limit: every job reaching its usual peak at once, and one of them
	// going all the way. A start the booked rule below admits is admitted
	// too, so measured admission never takes fewer starts than booked did.
	//
	// The guard is deliberately the sum, not the largest single growth: on
	// 4 November 2026 bursts of starts on ci-nl-02 and ci-nl-01, each admitted
	// on the measurement, grew together into the machines' memory and the
	// kernel killed draft-affected runs below their limits. Replayed against
	// that day, the summed guard refuses those bursts, where the largest
	// single growth admitted 3-21 starts before each kill; against 6 November
	// it admits none of the starts the booking refused. It adds starts only
	// where runners are booked far above what their jobs typically use.
	AdmissionMeasured = "measured"
	// AdmissionBooked also holds every start to the booking ceiling: the
	// machine's allocatable memory times the overcommit, against what every
	// runner on it is booked for. The behaviour of 1.4.1-vision.8 and before.
	AdmissionBooked = "booked"
)

// AdmissionModes is every value scheduler.memory_admission takes.
var AdmissionModes = []string{AdmissionMeasured, AdmissionBooked}

// admitByMeasure reports whether the policy admits starts on the measured
// free memory alone (scheduler.memory_admission=measured). Anything else, the
// zero value included, keeps the booking ceiling.
func (p Policy) admitByMeasure() bool { return p.MemoryAdmission == AdmissionMeasured }

const (
	// BookingMinSamples is the fewest measured runs a booking is taken from.
	// Fewer, and the runner is booked at its whole size: one or two runs say
	// little about the next.
	BookingMinSamples = 5
	// PoolBookingRuns is how many of a pool's most recent measured runs its
	// booking is taken from.
	PoolBookingRuns = 100
	// DefaultBookingHeadroomPercent is scheduler.memory_booking_headroom_percent
	// unset: a fourth more than the ninetieth percentile.
	DefaultBookingHeadroomPercent = 25
	// DefaultMachineLabel is scheduler.machine_label unset: hosts carrying the
	// same value of this label are agents on one machine and share one memory
	// ceiling.
	DefaultMachineLabel = "host"
)

// BookingInputs is what the overcommitted memory ledger books runners from,
// read by the caller like the job history: the scheduler reads no database.
type BookingInputs struct {
	// PoolRuns is each pool's most recent measured runs, newest first, at most
	// PoolBookingRuns of them, keyed by pool ID.
	PoolRuns map[string][]store.JobPeak
	// RunnerJobs is the job GitHub says each runner is running, keyed by runner
	// ID. Its history is in Snapshot.JobHistory under every pool the job has
	// runs filed under: the runner's own is read first, and the others where
	// that says too little (booker.jobOn).
	RunnerJobs map[string]store.JobUsageKey
}

// historyBooking is what the runs of one job, or of one pool, say a runner
// running it should be booked for: the ninetieth percentile of their peaks
// with headroomPercent more, rounded up to a size, and never below what the
// largest run the kernel killed for memory needed. A killed run counts as
// having needed half as much again as the limit it hit, as in Profile. ok is
// false when there are fewer than BookingMinSamples runs to go on.
func historyBooking(peaks []store.JobPeak, headroomPercent int) (int64, bool) {
	var mem []int64
	var killed int64
	for _, p := range peaks {
		m := p.MemoryMB
		if p.OOMKilled {
			m = int64(math.Ceil(float64(max(m, p.GrantedMemoryMB)) * ProfileOOMGrowth))
			killed = max(killed, m)
		}
		if m > 0 {
			mem = append(mem, m)
		}
	}
	if len(mem) < BookingMinSamples {
		return 0, false
	}
	slices.Sort(mem)
	need := max(mem[percentileIndex(len(mem))], killed)
	scaled := math.Ceil(float64(need) * float64(100+max(headroomPercent, 0)) / 100)
	return int64(math.Ceil(scaled/profileMemoryStep)) * profileMemoryStep, true
}

// The bases a runner's booking is taken from, as the Hosts page and a reason say them.
const (
	// basisTyped is the runner's whole size: booking is typed, too little is
	// known, or the runner has been lent memory.
	basisTyped = "typed"
	// basisJob is the history of the job the runner is running.
	basisJob = "job"
	// basisPool is the pool's history, or the jobs waiting on it: the runner
	// has no job yet.
	basisPool = "pool"
	// basisRaised is a runner whose job needs more than its size, which
	// scheduler.history_raise lets it grow into (HistoryGrantFor): booked at
	// what it may grow to, above its size.
	basisRaised = "raised"
)

// booker books runners by history. A nil booker books every runner at its
// whole size.
type booker struct {
	headroom   int
	jobs       map[store.JobUsageKey][]store.JobPeak
	runnerJobs map[string]store.JobUsageKey
	// unknown is what the pool's own recent runs say a runner of it is booked
	// for while its job is not known, by pool ID; a pool missing from it books
	// such a runner whole. waiting raises it for the jobs now waiting.
	unknown map[string]int64
	// waiting is, by pool ID, what each job now waiting that a runner of the
	// pool could be handed is known to book it for (jobOn), heaviest first.
	// The runners of a pool on one machine that have no job yet take these in
	// turn (unassigned): one figure for one runner, because one waiting job
	// lands on one runner.
	waiting map[string][]int64
	// elsewhere is jobOn's answer from the pools a job has runs filed under
	// other than the runner's own, worked out once a pass, keyed by the job
	// with the runner's pool. jobPools is the pools each job has history
	// under, built the first time one is asked for.
	elsewhere map[store.JobUsageKey]jobBooking
	jobPools  map[jobName][]string
	// pools is every pool of the pass by ID, for what peaksElsewhere reads of
	// the pool another history is filed under.
	pools map[string]*store.Pool
	// byJob is each job's booking, worked out once a pass: several runners
	// run the same job, and every live runner is booked on every pass.
	byJob map[store.JobUsageKey]jobBooking
	// raise is scheduler.history_raise on: a runner whose job needs more than
	// its size, and that the memory valve will let grow into it, is booked at
	// what it may grow to.
	raise bool
	// typical is, by pool ID, the median of the pool's recent measured runs:
	// what a runner of it with no job yet is expected to use under measured
	// admission's growth guard. A pool missing from it expects the size.
	typical map[string]int64
}

// expectedPeak is what the runs of one job, or of one pool, say a run peaks
// at: the q-th percentile of their peaks, a run killed for memory counting at
// the limit it hit, with no headroom. ok is false below BookingMinSamples runs.
func expectedPeak(peaks []store.JobPeak, q float64) (int64, bool) {
	var mem []int64
	for _, p := range peaks {
		m := p.MemoryMB
		if p.OOMKilled {
			m = max(m, p.GrantedMemoryMB)
		}
		if m > 0 {
			mem = append(mem, m)
		}
	}
	if len(mem) < BookingMinSamples {
		return 0, false
	}
	slices.Sort(mem)
	i := int(math.Ceil(q*float64(len(mem)))) - 1
	return mem[min(max(i, 0), len(mem)-1)], true
}

// expected is what live runner r of p on h is expected to peak at, for
// measured admission's growth guard, and its limit: its job's ninetieth
// percentile once GitHub has said which job it took, its pool's median before,
// its limit where neither is known. Never above the limit, which is its whole
// charge, or what history_raise lets it grow to where that is more.
func (b *booker) expected(p *store.Pool, h *store.Host, r *store.Runner) (peak, limit int64) {
	booked, charge, basis := b.runner(p, h, r)
	limit = charge
	if basis == basisRaised {
		limit = max(limit, booked)
	}
	if b == nil {
		return limit, limit
	}
	peak = limit
	if key, ok := b.runnerJobs[r.ID]; ok {
		if e, known := b.expectedOn(p, key); known {
			peak = e
		}
	} else if e, known := b.typical[p.ID]; known {
		peak = e
	}
	return min(peak, limit), limit
}

// typicalStart is what a runner of p placed now at sizeMB is expected to peak
// at under the growth guard: its pool's median run, or what the jobs waiting
// need where the pass places for that (need, from history_sizing=on), never
// above the size. The size where the pool's median is not known.
func (b *booker) typicalStart(p *store.Pool, sizeMB int64, need *Requirement) int64 {
	if b == nil || sizeMB <= 0 {
		return sizeMB
	}
	e, known := b.typical[p.ID]
	if !known {
		return sizeMB
	}
	if need != nil {
		e = max(e, need.MemoryMB)
	}
	return min(e, sizeMB)
}

type jobBooking struct {
	mb    int64
	known bool
}

// job is the booking the history of one job on one pool gives, and whether it
// gives one.
func (b *booker) job(key store.JobUsageKey) (int64, bool) {
	if got, ok := b.byJob[key]; ok {
		return got.mb, got.known
	}
	mb, known := historyBooking(b.jobs[key], b.headroom)
	if b.byJob == nil {
		b.byJob = map[store.JobUsageKey]jobBooking{}
	}
	b.byJob[key] = jobBooking{mb, known}
	return mb, known
}

// jobName is a job as its history names it, whichever pool its runs are filed
// under.
type jobName struct{ repo, workflow, job string }

// jobOn is what the history of a job books a runner of p for, and whether it
// says: the job's runs filed under p where there are enough of them, as
// always, and otherwise its runs filed under other pools.
//
// A job's runs are filed under the pool that claimed the job when it was
// queued, and GitHub hands a job to any runner whose labels satisfy it. Where
// two pools' labels overlap (zoomies-pr and zoomies-pr-browser both carry
// ci-docker and sa-ci-pr), a runner of one takes jobs the other claimed, and
// under its own pool that job has no history at all. On 1 December 2026 two
// zoomies-pr runners on ci-nl-01, each running draft-affected-guardrails (4 GB
// peaks, booked 10 GB under zoomies-pr-browser), were booked their whole 32 GB:
// 64 GB against a ceiling of 59.9 GB, on a machine using 4 GB.
//
// The pool is part of a history's key for two reasons, and both are kept. A
// pool with a smaller limit caps what its runs can show, so a figure from
// elsewhere is taken only from runs that were granted at least p's typed
// memory (and from runs the kernel killed, which say the limit was too little
// whatever it was), and never for a pool with no typed size to hold them to.
// And a docker-in-docker pool measures its daemon too, so a pool that is one
// reads only the runs of pools that are. Where several pools say, the largest
// figure is taken. A job with too little such history anywhere books its
// runner whole, as before.
func (b *booker) jobOn(p *store.Pool, key store.JobUsageKey) (int64, bool) {
	key.PoolID = p.ID
	if mb, known := b.job(key); known {
		return mb, true
	}
	if got, ok := b.elsewhere[key]; ok {
		return got.mb, got.known
	}
	var got jobBooking
	for _, peaks := range b.peaksElsewhere(p, key) {
		if mb, known := historyBooking(peaks, b.headroom); known {
			got = jobBooking{max(got.mb, mb), true}
		}
	}
	if b.elsewhere == nil {
		b.elsewhere = map[store.JobUsageKey]jobBooking{}
	}
	b.elsewhere[key] = got
	return got.mb, got.known
}

// expectedOn is expectedPeak's ninetieth percentile for a job on a runner of
// p, read from the same runs jobOn books it from: the growth guard and the
// booking must agree about what a runner's job is known to use.
func (b *booker) expectedOn(p *store.Pool, key store.JobUsageKey) (int64, bool) {
	key.PoolID = p.ID
	if _, known := b.job(key); known {
		return expectedPeak(b.jobs[key], 0.9)
	}
	var peak int64
	var any bool
	for _, peaks := range b.peaksElsewhere(p, key) {
		if e, known := expectedPeak(peaks, 0.9); known {
			peak, any = max(peak, e), true
		}
	}
	return peak, any
}

// peaksElsewhere is the runs of a job filed under each pool other than p that
// say what it uses on a runner of p: those granted at least p's typed memory,
// and those the kernel killed. None for a pool with no typed memory, and for a
// docker-in-docker pool none from a pool that is not one, or that the pass no
// longer has.
func (b *booker) peaksElsewhere(p *store.Pool, key store.JobUsageKey) [][]store.JobPeak {
	typed := p.Resources.MemoryMB
	if typed <= 0 {
		return nil
	}
	if b.jobPools == nil {
		b.jobPools = make(map[jobName][]string, len(b.jobs))
		for k := range b.jobs {
			n := jobName{k.Repo, k.Workflow, k.JobName}
			b.jobPools[n] = append(b.jobPools[n], k.PoolID)
		}
	}
	var out [][]store.JobPeak
	for _, id := range b.jobPools[jobName{key.Repo, key.Workflow, key.JobName}] {
		if id == p.ID {
			continue
		}
		if o := b.pools[id]; p.DockerMode == store.DockerDinD && (o == nil || o.DockerMode != store.DockerDinD) {
			continue
		}
		key.PoolID = id
		var kept []store.JobPeak
		for _, run := range b.jobs[key] {
			if run.OOMKilled || run.GrantedMemoryMB >= typed {
				kept = append(kept, run)
			}
		}
		if len(kept) > 0 {
			out = append(out, kept)
		}
	}
	return out
}

// newBooker works out each pool's booking for a runner whose job is not yet
// known: what the pool's own recent runs say (unknown), and what each job now
// waiting that such a runner could be handed is known to use (waiting).
// GitHub, not Zoomies, decides which waiting job an idle runner takes, so the
// runners that may yet take the heavy ones are booked for them (unassigned);
// the pool's own figure covers the jobs whose history is too short to say. A
// pool with too little history of its own books such a runner whole.
func newBooker(mode string, headroom int, in *BookingInputs, history map[store.JobUsageKey][]store.JobPeak, pools []*store.Pool, demand map[string][]*store.Job) *booker {
	if mode != BookingHistory || in == nil {
		return nil
	}
	b := &booker{headroom: headroom, jobs: history, runnerJobs: in.RunnerJobs, unknown: map[string]int64{}, typical: map[string]int64{},
		pools: make(map[string]*store.Pool, len(pools))}
	for _, p := range pools {
		if p == nil {
			continue
		}
		b.pools[p.ID] = p
		if e, ok := expectedPeak(in.PoolRuns[p.ID], 0.5); ok {
			b.typical[p.ID] = e
		}
		if mb, ok := historyBooking(in.PoolRuns[p.ID], headroom); ok {
			b.unknown[p.ID] = mb
		}
	}
	b.lineUp(pools, demand)
	return b
}

// lineUp fills waiting: for each pool with a figure of its own, what every job
// now waiting that one of its runners could be handed books such a runner for,
// heaviest first.
//
// "Could be handed" is GitHub's rule, not the claim: a job waits on the one
// pool that claimed it (demand), but any runner whose labels satisfy it may
// take it, so a job counts for every pool of its installation whose labels do
// (poolTakes), enabled or not, because a disabled pool's live runners still
// take jobs. A job two pools could take is counted for both: the ledger cannot
// know which runner gets it, and a bound has to hold either way.
func (b *booker) lineUp(pools []*store.Pool, demand map[string][]*store.Job) {
	var prepared [][]string
	// takers is the pools that could be handed each kind of job, by what
	// bestOf reads of one (appendClaimKey), which is also all this reads.
	takers := map[string][]*store.Pool{}
	kind := make([]byte, 0, 128)
	for _, claimed := range pools {
		if claimed == nil {
			continue
		}
		for _, j := range demand[claimed.ID] {
			if j == nil {
				continue
			}
			if prepared == nil {
				prepared = preparedLabels(pools)
			}
			names := store.NormalizeLabels(j.Labels)
			kind = appendClaimKey(kind[:0], names, j)
			kind = appendKeyPart(kind, claimed.ID)
			ps, seen := takers[string(kind)]
			if !seen {
				job := labelsOf(names)
				for i, p := range pools {
					if p == nil {
						continue
					}
					if _, known := b.unknown[p.ID]; !known {
						continue
					}
					if p.ID == claimed.ID || (p.InstallationID == j.InstallationID && poolTakes(p, prepared[i], job)) {
						ps = append(ps, p)
					}
				}
				takers[string(kind)] = ps
			}
			for _, p := range ps {
				if mb, known := b.jobOn(p, store.JobUsageKey{Repo: j.Repo, Workflow: j.Workflow, JobName: j.JobName}); known {
					if b.waiting == nil {
						b.waiting = map[string][]int64{}
					}
					b.waiting[p.ID] = append(b.waiting[p.ID], mb)
				}
			}
		}
	}
	for _, mbs := range b.waiting {
		slices.SortFunc(mbs, func(x, y int64) int { return cmp.Compare(y, x) })
	}
}

// unassigned is what a runner of p with no job yet is booked for, and whether
// p has a figure at all: the pool's own figure, raised to that of the
// rank-th heaviest job waiting that it could be handed (rank from 0).
//
// The rank is the runner's place among the runners of its pool on its machine
// that have no job yet (unassignedRanks). One waiting job lands on one runner,
// so the worst that k such runners can be handed is the k heaviest jobs
// waiting, and that is what they are booked for between them: the first for
// the heaviest, the second for the next, and one past the last waiting job at
// the pool's own figure. Every one of them used to be booked for the
// heaviest: on 1 December 2026 one draft-affected-typecheck (24 GB) waiting
// beside fifty light jobs had every new runner book 24 GB, and two or three
// could start on a server at a time.
//
// The ranks are counted on each machine apart, never across the fleet: the
// heaviest job may land on any machine with a runner free, so each machine's
// ledger assumes it lands there.
func (b *booker) unassigned(p *store.Pool, rank int) (int64, bool) {
	mb, known := b.unknown[p.ID]
	if !known {
		return 0, false
	}
	if w := b.waiting[p.ID]; rank >= 0 && rank < len(w) {
		mb = max(mb, w[rank])
	}
	return mb, true
}

// runner is what one live runner r of p on h is booked for in the
// overcommitted ledger, its whole charge (RunnerCharge) and the basis.
//
// It is the job's own history once GitHub has said which job the runner took
// (jobOn), and the pool's figure raised for the jobs waiting (unassigned)
// before. runner books a runner with no job for the heaviest job waiting;
// runnerAt books it for the one its rank on its machine gives it. It is never
// more than the charge,
// because a runner cannot use more than its limit, and never less than what
// the runner was last measured using, because a job heavier than its history
// is heavier now. A runner lent memory by the valve is booked whole: it was
// lent because it was using what it had. A job with too little history books
// its runner whole.
//
// The one exception to "never more than the charge" is a runner whose job is
// heavier than its size under scheduler.history_raise: the valve will let it
// grow to its job's need (HistoryGrantFor), so it is booked at that ceiling,
// lent memory or not, and the machine's one ceiling counts what it is about to
// take rather than what it was created with.
func (b *booker) runner(p *store.Pool, h *store.Host, r *store.Runner) (booked, charge int64, basis string) {
	return b.runnerAt(p, h, r, 0)
}

// runnerAt is runner for a runner whose place among the runners of its pool
// on its machine with no job yet is rank (unassignedRanks); the rank is not
// read for a runner that has a job.
func (b *booker) runnerAt(p *store.Pool, h *store.Host, r *store.Runner, rank int) (booked, charge int64, basis string) {
	charge = RunnerCharge(p, h, r).MemoryMB
	if b == nil || charge <= 0 || r == nil {
		return charge, charge, basisTyped
	}
	if b.raise && h != nil && h.Supports(ElasticMemoryFeature) {
		// Only where the agent can lend: elsewhere the grant is never carried
		// out, and booking it would hold memory for a raise that cannot come.
		if key, ok := b.runnerJobs[r.ID]; ok {
			key.PoolID = p.ID
			if need, known := raiseNeedMB(b.jobs[key], b.headroom); known {
				if g, ok := HistoryGrantFor(p, h, r, need); ok && g.CeilingMB > charge {
					return g.CeilingMB, charge, basisRaised
				}
			}
		}
	}
	if r.LentMemoryMB > 0 {
		return charge, charge, basisTyped
	}
	var need int64
	if key, ok := b.runnerJobs[r.ID]; ok {
		mb, known := b.jobOn(p, key)
		if !known {
			return charge, charge, basisTyped
		}
		need, basis = mb, basisJob
	} else {
		mb, known := b.unassigned(p, rank)
		if !known {
			return charge, charge, basisTyped
		}
		need, basis = mb, basisPool
	}
	need = max(need, r.MemoryBytes>>20)
	if need >= charge {
		return charge, charge, basisTyped
	}
	return need, charge, basis
}

// start is what a runner of p placed now is booked for, at a size of sizeMB,
// on a machine where rank runners of p already have no job: the figure the
// next pass will book it at as the newest of them (unassigned), which is the
// pool's own figure raised to the heaviest waiting job the runners already
// there do not cover. It is raised to what the jobs waiting need where the
// pass is placing for that (need, from scheduler.history_sizing=on), and is
// never above the size. The size itself where the pool's figure is not known.
func (b *booker) start(p *store.Pool, sizeMB int64, need *Requirement, rank int) int64 {
	if b == nil || sizeMB <= 0 {
		return sizeMB
	}
	mb, known := b.unassigned(p, rank)
	if !known {
		return sizeMB
	}
	if need != nil {
		mb = max(mb, need.MemoryMB)
	}
	return min(mb, sizeMB)
}

// ranked reports whether r is one of the runners that take the waiting jobs'
// figures in turn: a runner with no job yet that the valve has lent nothing.
// One lent memory is booked whole, which covers whatever it is handed, so it
// takes no figure from the others.
func (b *booker) ranked(r *store.Runner) bool {
	if b == nil || r == nil || r.LentMemoryMB > 0 {
		return false
	}
	_, running := b.runnerJobs[r.ID]
	return !running
}

// bookingSlot is where runners with no job yet are counted: one pool's, on
// one machine.
type bookingSlot struct{ machine, pool string }

// slotOf is the bookingSlot of a runner of the pool on h: its machine (the
// value of the machine label, for agents sharing one) or, for a host that is
// a machine of its own, the host. The two are told apart so that a host
// cannot be named like another's machine.
func slotOf(h *store.Host, label, poolID string) bookingSlot {
	if m := machineOf(h, label); m != "" {
		return bookingSlot{"machine\x00" + m, poolID}
	}
	return bookingSlot{"host\x00" + h.ID, poolID}
}

// unassignedRanks gives every live runner with no job yet (ranked) its place
// among those of its pool on its machine, from 0, by runner ID, and how many
// there are in each slot.
//
// The order is oldest first, by creation and then ID. What a machine is booked
// for does not depend on it: its runners take the same figures between them in
// any order, so the machine's ledger moves only when a runner or a waiting job
// comes or goes. The order decides only which runner shows which figure, and
// oldest first keeps that still too: a runner placed now is the newest of its
// slot, so the rank start booked it at is the rank it has on the next pass,
// and when a runner takes a job the ones behind it move up to the figures it
// was booked for, while it is rebooked at its job's own.
func unassignedRanks(byID map[string]*store.Host, pools []*store.Pool, runners map[string][]*store.Runner, b *booker, label string) (map[string]int, map[bookingSlot]int) {
	if b == nil {
		return nil, nil
	}
	slots := map[bookingSlot][]*store.Runner{}
	for _, p := range pools {
		if p == nil {
			continue
		}
		for _, r := range runners[p.ID] {
			if r == nil || !r.State.Live() || !b.ranked(r) {
				continue
			}
			if h, ok := byID[r.HostID]; ok {
				s := slotOf(h, label, p.ID)
				slots[s] = append(slots[s], r)
			}
		}
	}
	ranks := map[string]int{}
	counts := make(map[bookingSlot]int, len(slots))
	for s, rs := range slots {
		slices.SortStableFunc(rs, func(x, y *store.Runner) int {
			if c := x.CreatedAt.Compare(y.CreatedAt); c != 0 {
				return c
			}
			return cmp.Compare(x.ID, y.ID)
		})
		for i, r := range rs {
			ranks[r.ID] = i
		}
		counts[s] = len(rs)
	}
	return ranks, counts
}

// machineOf is the machine a host is an agent on: the value of its
// machineLabel label, or "" for a host that is a machine of its own. Two agents
// on one box (a pull-request agent and a trusted one, each under its own
// user) each report the whole machine, and each would otherwise be booked
// for all of it.
func machineOf(h *store.Host, label string) string {
	if label == "" || h == nil {
		return ""
	}
	return h.Labels[label]
}

// HostBooking is how the overcommitted memory ledger saw one host in a pass:
// what its runners are booked for against what they were typed, and the
// machine whose ceiling they count against.
type HostBooking struct {
	// Mode is scheduler.memory_booking.
	Mode string `json:"mode"`
	// BookedMemoryMB is what the live runners on this host are booked for, and
	// TypedMemoryMB their whole sizes, which is what the ledger booked before
	// scheduler.memory_booking=history. ByHistory is how many runners are booked
	// below their size.
	BookedMemoryMB int64 `json:"booked_memory_mb"`
	TypedMemoryMB  int64 `json:"typed_memory_mb"`
	ByHistory      int   `json:"by_history,omitempty"`
	// RaisedByHistory is how many runners are booked above their size, at
	// what scheduler.history_raise lets them grow to for their job.
	RaisedByHistory int `json:"raised_by_history,omitempty"`
	// Machine is the value of scheduler.machine_label the host shares with
	// other agents, empty for a host that is a machine of its own.
	// MachineBookedMemoryMB is what every agent on that machine is booked for,
	// and MachineCeilingMB what they may be booked for between them. For a
	// host alone both are its own.
	Machine               string   `json:"machine,omitempty"`
	MachineHosts          []string `json:"machine_hosts,omitempty"`
	MachineBookedMemoryMB int64    `json:"machine_booked_memory_mb"`
	MachineTypedMemoryMB  int64    `json:"machine_typed_memory_mb"`
	MachineCeilingMB      int64    `json:"machine_ceiling_mb,omitempty"`
	// Overcommitted says the ledger above is the one the pass placed by: memory
	// is booked past the machine and the host had a fresh sample. Otherwise the
	// host is booked its runners' whole sizes against its own allocatable memory.
	Overcommitted bool `json:"overcommitted"`
	// Admission is scheduler.memory_admission. Measured, on an overcommitted
	// host, admits a start on the measured free memory alone and reads the
	// booking only to order hosts; booked also holds it to the ceiling.
	Admission string `json:"admission,omitempty"`
	// GrowthReserveMB is the growth guard measured admission holds back from
	// the machine's measured free memory with the reserve: ExpectedGrowthMB,
	// what every live runner on the host (on its machine, for an agent sharing
	// one) may still grow by from what it was last measured using to what its
	// job typically peaks at, plus LimitGrowthMB, the most any one of them may
	// grow past that to its limit. A runner its host's sample cannot contain
	// yet counts its start charge as what it uses.
	GrowthReserveMB  int64 `json:"growth_reserve_mb,omitempty"`
	ExpectedGrowthMB int64 `json:"expected_growth_mb,omitempty"`
	LimitGrowthMB    int64 `json:"limit_growth_mb,omitempty"`
}

// bookingTotals adds up what the live runners on each host are booked for and
// typed at, and the growth guard's two parts, by host ID, in one pass over the
// fleet. charges and pct are the start charges recorded for runners still
// pending (nil for none) and the start charge percentage.
//
// samples is, by host ID, the sample a runner on that host is judged pending
// against: for an agent sharing a machine, the machine's one sample
// (machineSamples), which is also what its measurement is charged against;
// a host absent from it is judged against its own. Growth and the
// measurement must agree about which runners the sample already contains,
// or a runner counted as using its start charge here is charged nowhere.
//
// label is scheduler.machine_label: the runners of a pool with no job yet are
// booked in turn for the jobs waiting on each machine apart (unassignedRanks).
// The second answer is how many such runners each slot has, which is the rank
// the next one placed there books at (booker.start).
func bookingTotals(hosts []*store.Host, pools []*store.Pool, runners map[string][]*store.Runner, b *booker, charges map[string]Reservation, pct int64, samples map[string]*store.Host, label string) (map[string]*HostBooking, map[bookingSlot]int) {
	out := make(map[string]*HostBooking, len(hosts))
	byID := make(map[string]*store.Host, len(hosts))
	for _, h := range hosts {
		if h == nil {
			continue
		}
		if _, dup := byID[h.ID]; !dup {
			byID[h.ID] = h
			out[h.ID] = &HostBooking{}
		}
	}
	ranks, unassigned := unassignedRanks(byID, pools, runners, b, label)
	for _, p := range pools {
		if p == nil {
			continue
		}
		for _, r := range runners[p.ID] {
			if r == nil || !r.State.Live() {
				continue
			}
			h, ok := byID[r.HostID]
			if !ok {
				continue
			}
			booked, charge, basis := b.runnerAt(p, h, r, ranks[r.ID])
			t := out[h.ID]
			t.BookedMemoryMB += booked
			t.TypedMemoryMB += charge
			// What it may still grow by, from what it uses now: to what its
			// job typically peaks at, summed, and past that to its limit, the
			// largest. A runner the host's sample cannot contain yet is
			// using its start charge, which the measurement is already
			// charged.
			peak, limit := b.expected(p, h, r)
			using := r.MemoryBytes >> 20
			sample := h
			if s, ok := samples[h.ID]; ok {
				sample = s
			}
			if pendingOn(sample, r) {
				// What the measurement is charged for it: no more, so
				// that what growth credits it with is charged somewhere.
				c, ok := charges[r.ID]
				if charges == nil {
					using = pendingShare(Reservation{MemoryMB: charge}, pct).MemoryMB
				} else {
					using = pendingRunnerCharge(Reservation{MemoryMB: charge}, c, ok, pct).MemoryMB
				}
			}
			t.ExpectedGrowthMB += max(peak-using, 0)
			t.LimitGrowthMB = max(t.LimitGrowthMB, limit-max(peak, using))
			t.GrowthReserveMB = t.ExpectedGrowthMB + t.LimitGrowthMB
			switch basis {
			case basisTyped:
			case basisRaised:
				t.RaisedByHistory++
			default:
				t.ByHistory++
			}
		}
	}
	return out, unassigned
}

// machineGroups is the hosts that share a machine, by machine, each listed
// once in host order. A machine with one agent is not a group.
func machineGroups(hosts []*store.Host, label string) map[string][]*store.Host {
	if label == "" {
		return nil
	}
	var out map[string][]*store.Host
	seen := map[string]bool{}
	all := map[string][]*store.Host{}
	for _, h := range hosts {
		m := machineOf(h, label)
		if m == "" || seen[h.ID] {
			continue
		}
		seen[h.ID] = true
		all[m] = append(all[m], h)
	}
	for m, hs := range all {
		if len(hs) < 2 {
			continue
		}
		if out == nil {
			out = map[string][]*store.Host{}
		}
		out[m] = hs
	}
	return out
}

// pendingAgainst is the memory of the live runners on hs that a sample taken
// at sampledAt cannot yet contain: those still starting, and those created or
// started since. It is hostTotals.add's pending, asked against one sample for
// runners on several agents of one machine.
//
// The first figure is their whole charges; the second is each at
// pendingRunnerCharge: its recorded start charge (charges,
// Snapshot.StartCharges), never below the start charge's share pct of it
// now, or its whole charge where none is recorded. pendingDebit combines them.
func pendingAgainst(hs []*store.Host, pools []*store.Pool, runners map[string][]*store.Runner, sample *store.Host, charges map[string]Reservation, pct int64) (int64, int64) {
	on := make(map[string]*store.Host, len(hs))
	for _, h := range hs {
		on[h.ID] = h
	}
	var out, charged int64
	for _, p := range pools {
		if p == nil {
			continue
		}
		for _, r := range runners[p.ID] {
			if r == nil || !r.State.Live() {
				continue
			}
			h, ok := on[r.HostID]
			if !ok {
				continue
			}
			starting := r.State == store.RunnerProvisioning || r.State == store.RunnerRegistering
			if starting || r.CreatedAt.After(sample.Usage.SampledAt) ||
				(r.ContainerStartedAt != nil && r.ContainerStartedAt.After(sample.Usage.SampledAt)) {
				full := RunnerCharge(p, h, r).MemoryMB
				out += full
				c, ok := charges[r.ID]
				charged += pendingRunnerCharge(Reservation{MemoryMB: full}, c, ok, pct).MemoryMB
			}
		}
	}
	return out, charged
}

// machineSample is the one sample a machine of several agents is measured
// by: the lowest available memory any of its agents sampled freshly, with the
// agents that have such a sample. Nil where none has.
func machineSample(members []*store.Host, now time.Time) (fresh []*store.Host, sample *store.Host) {
	for _, h := range members {
		if !h.Usage.Fresh(now) || h.Usage.MemoryAvailableMB == nil {
			continue
		}
		fresh = append(fresh, h)
		if sample == nil || *h.Usage.MemoryAvailableMB < *sample.Usage.MemoryAvailableMB {
			sample = h
		}
	}
	return fresh, sample
}

// machineSamples is, by host ID, the machine sample (machineSample) each agent
// of a machine group is measured by, for every group that has one.
func machineSamples(groups map[string][]*store.Host, now time.Time) map[string]*store.Host {
	var out map[string]*store.Host
	for _, members := range groups {
		_, sample := machineSample(members, now)
		if sample == nil {
			continue
		}
		if out == nil {
			out = map[string]*store.Host{}
		}
		for _, h := range members {
			out[h.ID] = sample
		}
	}
	return out
}
