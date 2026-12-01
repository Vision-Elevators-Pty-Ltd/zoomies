package scheduler

import (
	"github.com/eyupio/zoomies/internal/store"
	"maps"
	"slices"
)

type accountBudget struct {
	remaining, growthSum, growthMax int64
	reading                         store.AccountMemory
}

func (hs *hostSet) accountCharge(typed int64) int64 {
	var need int64
	if hs.need != nil {
		need = hs.need.MemoryMB
	}
	return startCharge(typed, need, hs.startChargePercent)
}

type accountMember struct {
	host    *store.Host
	kind    store.BackendKind
	reading *store.AccountMemory
}

// seedAccounts keeps account measurements independent of the machine's. One
// host may run container and process backends under different cgroups. Where
// backends report the same limiting ancestor on the same machine, they share
// the budget, including pending starts on every member of that group.
func (hs *hostSet) seedAccounts(pools []*store.Pool, runners map[string][]*store.Runner, machineLabel string) {
	groups := map[string][]accountMember{}
	for _, h := range hs.hosts {
		for _, kind := range slices.Sorted(maps.Keys(h.Usage.AccountMemory)) {
			m := h.Usage.AccountMemory[kind]
			if !m.Valid() {
				continue
			}
			if hs.accounts == nil {
				hs.accounts = map[string]map[store.BackendKind][]*accountBudget{}
			}
			if hs.accounts[h.ID] == nil {
				hs.accounts[h.ID] = map[store.BackendKind][]*accountBudget{}
			}
			readings := []*store.AccountMemory{m}
			for i := range m.Ancestors {
				readings = append(readings, &m.Ancestors[i])
			}
			for _, reading := range readings {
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
		hs.seedAccount(groups[key], pools, runners)
	}
}

func (hs *hostSet) seedAccount(members []accountMember, pools []*store.Pool, runners map[string][]*store.Runner) {
	// Keep each host once even when two of its backends share a cgroup. Only
	// runners of a backend actually in this cgroup count against its sample.
	var hosts []*store.Host
	allowed := map[string]map[store.BackendKind]bool{}
	var reserve int64
	for _, member := range members {
		h := member.host
		if allowed[h.ID] == nil {
			hosts = append(hosts, h)
			allowed[h.ID] = map[store.BackendKind]bool{}
		}
		allowed[h.ID][member.kind] = true
		reserve = max(reserve, h.MemoryReserve())
	}
	selected := map[string][]*store.Runner{}
	for _, p := range pools {
		if p == nil {
			continue
		}
		for _, r := range runners[p.ID] {
			if r != nil && allowed[r.HostID][p.Backend] {
				selected[p.ID] = append(selected[p.ID], r)
			}
		}
	}
	budget := &accountBudget{}
	var sample *store.Host
	for _, member := range members {
		h := member.host
		if !h.Usage.Fresh(hs.now) {
			continue
		}
		full, charged := pendingAgainst(hosts, pools, selected, h, hs.startCharges, chargePercent(hs.startChargePercent))
		pending := pendingDebit(Reservation{MemoryMB: full}, Reservation{MemoryMB: charged}, hs.startCharges != nil, chargePercent(hs.startChargePercent)).MemoryMB
		m := member.reading
		left := m.LimitMB - m.CurrentMB - reserve - pending
		if sample == nil || left < budget.remaining {
			budget.remaining, sample = left, h
			budget.reading = *m
		}
	}
	if sample == nil {
		for _, member := range members {
			hs.accounts[member.host.ID][member.kind] = append(hs.accounts[member.host.ID][member.kind], &accountBudget{reading: *member.reading})
		}
		return
	}
	// Reuse measured machine admission's expected peaks and growth to limit,
	// judged against the account's sample, never a sibling machine sample.
	samples := map[string]*store.Host{}
	for _, h := range hosts {
		samples[h.ID] = sample
	}
	totals := bookingTotals(hosts, pools, selected, hs.book, hs.startCharges, chargePercent(hs.startChargePercent), samples)
	for _, h := range hosts {
		budget.growthSum += totals[h.ID].ExpectedGrowthMB
		budget.growthMax = max(budget.growthMax, totals[h.ID].LimitGrowthMB)
	}
	for _, member := range members {
		if member.host.Usage.Fresh(hs.now) {
			hs.accounts[member.host.ID][member.kind] = append(hs.accounts[member.host.ID][member.kind], budget)
		} else {
			hs.accounts[member.host.ID][member.kind] = append(hs.accounts[member.host.ID][member.kind], &accountBudget{reading: *member.reading})
		}
	}
}

// accountRequired includes the same growth guard as measured machine
// admission, without its booked-rule exception: the account's throttle
// threshold is a physical boundary, even when the machine ledger has room.
func (hs *hostSet) accountRequired(p *store.Pool, typed int64, budget *accountBudget) int64 {
	charge := hs.accountCharge(typed)
	expected, toLimit := hs.startGrowth(p, typed, charge)
	return charge + budget.growthSum + expected + max(budget.growthMax, toLimit)
}

func (hs *hostSet) growAccount(h *store.Host, p *store.Pool, typed, charge int64) {
	for _, budget := range hs.accounts[h.ID][p.Backend] {
		expected, toLimit := hs.startGrowth(p, typed, charge)
		budget.growthSum += expected
		budget.growthMax = max(budget.growthMax, toLimit)
	}
}

func (hs *hostSet) debitAccount(id string, kind store.BackendKind, charge int64) {
	for _, budget := range hs.accounts[id][kind] {
		budget.remaining -= charge
	}
}

func (hs *hostSet) accountShortage(h *store.Host, p *store.Pool, typed int64) *accountBudget {
	for _, budget := range hs.accounts[h.ID][p.Backend] {
		if budget.remaining < hs.accountRequired(p, typed, budget) {
			return budget
		}
	}
	return nil
}
