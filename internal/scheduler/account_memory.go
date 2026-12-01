package scheduler

import (
	"encoding/json"
	"maps"
	"slices"
	"time"

	"github.com/eyupio/zoomies/internal/store"
)

// AccountCheck is diagnostic only. Keeping it outside the placement JSON lets
// shadow use the exact same ledger, scores, holds and actions as off.
type AccountCheck struct {
	Host                                                     string
	Account                                                  string
	Pool                                                     string
	LimitMB, NonReclaimableMB, MarginMB, PendingMB, ChargeMB int64
	MachineAdmitted                                          bool
	ChargeKnown                                              bool
	Fresh                                                    bool
	WouldRefuse, Covered                                     bool
}

type accountBudget struct {
	remaining, used, pending, margin int64
	reading                          store.AccountMemory
	fresh                            bool
}

type accountMember struct {
	host    *store.Host
	kind    store.BackendKind
	reading *store.AccountMemory
}

func accountMargin(limit int64) int64 { return min((limit+99)/100, 256) }

// Candidates can take any queued job. Use the heaviest known waiting peak,
// just as booking uses the heaviest waiting job, without booking's headroom.
func newAccountBooker(in *BookingInputs, history map[store.JobUsageKey][]store.JobPeak, pools []*store.Pool, demand map[string][]*store.Job) *booker {
	b := newBooker(BookingHistory, 0, in, history, pools, demand)
	if b == nil {
		return nil
	}
	for _, p := range pools {
		if p == nil {
			continue
		}
		peak, known := b.typical[p.ID]
		if !known {
			continue
		}
		for _, j := range demand[p.ID] {
			if j == nil {
				continue
			}
			key := store.JobUsageKey{PoolID: p.ID, Repo: j.Repo, Workflow: j.Workflow, JobName: j.JobName}
			if e, ok := expectedPeak(history[key], .9); ok {
				peak = max(peak, e)
			}
		}
		b.typical[p.ID] = peak
	}
	return b
}

// History sizing can raise an unspecified pool above its slot share after
// selection. Assess that final size even when machine memory is unknown.
func (hs *hostSet) accountSize(h *store.Host, p *store.Pool, typed int64) int64 {
	if hs.need != nil && p.Resources.MemoryMB <= 0 {
		typed = max(typed, hs.need.MemoryMB)
	}
	if target := hs.raiseTo(h, p); target > 0 {
		typed = target
	}
	return typed
}

func (hs *hostSet) accountCharge(p *store.Pool, typed int64) int64 {
	return hs.accountBook.typicalStart(p, typed, hs.need)
}

// Each limiting path on a labelled physical machine has one ledger, shared by
// every reporting backend below it. Pick the least remaining sample, including
// pending growth calculated against that sample's observation, never receipt.
func (hs *hostSet) seedAccounts(pools []*store.Pool, runners map[string][]*store.Runner, machineLabel string) {
	groups := map[string][]accountMember{}
	samples := map[string]accountRunnerSample{}
	for _, rs := range runners {
		for _, r := range rs {
			if r == nil {
				continue
			}
			var stats accountRunnerSample
			if json.Unmarshal(r.ResourceSample, &stats) == nil {
				samples[r.ID] = stats
			}
		}
	}
	hs.accounts = map[string]map[store.BackendKind][]*accountBudget{}
	for _, h := range hs.hosts {
		for _, kind := range slices.Sorted(maps.Keys(h.Usage.AccountMemory)) {
			m := h.Usage.AccountMemory[kind]
			if !m.Valid() {
				continue
			}
			if hs.accounts[h.ID] == nil {
				hs.accounts[h.ID] = map[store.BackendKind][]*accountBudget{}
			}
			readings := []*store.AccountMemory{m}
			for i := range m.Ancestors {
				readings = append(readings, &m.Ancestors[i])
			}
			for _, reading := range readings {
				// A namespace root does not identify the same physical cgroup
				// on another agent. Keep it local unless its path is known.
				key := "host:" + h.ID
				if machine := machineOf(h, machineLabel); machine != "" && reading.Cgroup != "/" {
					key = "machine:" + machine
				}
				key += "\x00" + reading.Cgroup
				groups[key] = append(groups[key], accountMember{h, kind, reading})
			}
		}
	}
	for _, key := range slices.Sorted(maps.Keys(groups)) {
		hs.seedAccount(groups[key], pools, runners, samples)
	}
}

type accountRunnerSample struct {
	SampledAt       *time.Time `json:"sampled_at"`
	WorkingSetBytes int64      `json:"working_set_bytes"`
}

func (hs *hostSet) seedAccount(members []accountMember, pools []*store.Pool, runners map[string][]*store.Runner, samples map[string]accountRunnerSample) {
	allowed := map[string]map[store.BackendKind]bool{}
	hosts := map[string]*store.Host{}
	for _, m := range members {
		hosts[m.host.ID] = m.host
		if allowed[m.host.ID] == nil {
			allowed[m.host.ID] = map[store.BackendKind]bool{}
		}
		allowed[m.host.ID][m.kind] = true
	}
	var selected *accountBudget
	for _, member := range members {
		m := member.reading
		b := &accountBudget{reading: *m, used: m.NonReclaimableMB(), margin: accountMargin(m.LimitMB), fresh: m.Fresh(hs.now)}
		// Stale data is not zero use. Enforcement waits for the next observation.
		if b.fresh {
			creditLeft := b.used
			for _, p := range pools {
				if p == nil {
					continue
				}
				for _, r := range runners[p.ID] {
					if r == nil || !r.State.Live() || !allowed[r.HostID][p.Backend] {
						continue
					}
					expected, _ := hs.accountBook.expected(p, hosts[r.HostID], r)
					credit := int64(0)
					stats := samples[r.ID]
					// Only an exactly co-observed runner can release aggregate debit.
					// An older runner sample can describe memory that has since moved to
					// another process, just as a newer sample can postdate this aggregate.
					// Missing lifecycle/sample times retain the full expected debit. Cap
					// total credits at the aggregate so disagreeing reads over-count.
					if stats.SampledAt != nil &&
						!r.CreatedAt.IsZero() && !stats.SampledAt.Before(r.CreatedAt) &&
						r.ContainerStartedAt != nil && !stats.SampledAt.Before(*r.ContainerStartedAt) &&
						stats.SampledAt.Equal(m.ObservedAt) &&
						r.State != store.RunnerProvisioning && r.State != store.RunnerRegistering {
						credit = min(max(stats.WorkingSetBytes, 0)>>20, expected, creditLeft)
					}
					creditLeft -= credit
					b.pending += max(expected-credit, 0)
				}
			}
			b.remaining = m.LimitMB - b.margin - b.used - b.pending
		}
		if selected == nil || b.remaining < selected.remaining {
			selected = b
		}
	}
	for _, m := range members {
		hs.accounts[m.host.ID][m.kind] = append(hs.accounts[m.host.ID][m.kind], selected)
	}
}

func (hs *hostSet) accountShortage(h *store.Host, p *store.Pool, typed int64) *accountBudget {
	for _, b := range hs.accounts[h.ID][p.Backend] {
		if charge := hs.accountCharge(p, typed); !b.fresh || charge <= 0 || b.remaining < charge {
			return b
		}
	}
	return nil
}

func (hs *hostSet) accountAdmits(h *store.Host, p *store.Pool, typed int64, machine bool) bool {
	if hs.accountMode != "enforce" {
		return true
	}
	refused := false
	for _, b := range hs.accounts[h.ID][p.Backend] {
		charge := hs.accountCharge(p, typed)
		if b.fresh && charge > 0 && b.remaining >= charge {
			continue
		}
		refused = true
		hs.accountChecks = append(hs.accountChecks, AccountCheck{Host: h.ID, Account: b.reading.Cgroup, Pool: p.ID, LimitMB: b.reading.LimitMB,
			NonReclaimableMB: b.used, MarginMB: b.margin, PendingMB: b.pending, ChargeMB: charge, MachineAdmitted: machine, ChargeKnown: charge > 0, Fresh: b.fresh, WouldRefuse: true, Covered: true})
	}
	return !refused || hs.accountMode != "enforce"
}

func (hs *hostSet) debitAccount(h *store.Host, p *store.Pool, typed int64) {
	if hs.accountMode != "shadow" && hs.accountMode != "enforce" {
		return
	}
	if hs.accountSeed != nil {
		seed := hs.accountSeed
		hs.accountSeed = nil
		seed()
	}
	charge := hs.accountCharge(p, typed)
	if hs.accountMode == "shadow" {
		budgets := hs.accounts[h.ID][p.Backend]
		if len(budgets) == 0 && len(hs.accountChecks) < 256 {
			hs.accountChecks = append(hs.accountChecks, AccountCheck{Host: h.ID, Pool: p.ID, MachineAdmitted: true, ChargeMB: charge, ChargeKnown: charge > 0})
		}
		for _, b := range budgets {
			if len(hs.accountChecks) >= 256 {
				break
			}
			hs.accountChecks = append(hs.accountChecks, AccountCheck{Host: h.ID, Pool: p.ID, Account: b.reading.Cgroup, LimitMB: b.reading.LimitMB, NonReclaimableMB: b.used, MarginMB: b.margin, PendingMB: b.pending, ChargeMB: charge, ChargeKnown: charge > 0, MachineAdmitted: true, Fresh: b.fresh, Covered: true, WouldRefuse: !b.fresh || charge <= 0 || b.remaining < charge})
		}
	}
	for _, b := range hs.accounts[h.ID][p.Backend] {
		b.remaining -= charge
		b.pending += charge
	}
}
