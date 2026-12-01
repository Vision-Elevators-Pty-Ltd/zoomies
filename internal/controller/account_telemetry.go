package controller

import (
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/eyupio/zoomies/internal/scheduler"
	"github.com/eyupio/zoomies/internal/store"
)

const accountHostLimit = 256
const accountStateLimit = 4096
const accountWindow = time.Hour

// host_samples has fixed scalar columns. Extending it needs a migration, so
// account history is a bounded, restart-volatile window exposed by the host API.
// A minute retains the largest non-reclaimable sample of each limiting scope.
type AccountMemoryPeak struct {
	Backend          store.BackendKind   `json:"backend"`
	Account          store.AccountMemory `json:"sample"`
	NonReclaimableMB int64               `json:"non_reclaimable_mb"`
}
type AccountMemoryView struct {
	Latest          map[store.BackendKind]*store.AccountMemory `json:"latest"`
	ReceivedAt      time.Time                                  `json:"received_at"`
	RollingMax      []AccountMemoryPeak                        `json:"rolling_max"`
	WindowSeconds   int64                                      `json:"window_seconds"`
	RetainedMinutes int                                        `json:"retained_minutes"`
}
type accountMinute struct {
	at    time.Time
	peaks map[string]AccountMemoryPeak
}
type accountHostTelemetry struct {
	latest     map[store.BackendKind]*store.AccountMemory
	receivedAt time.Time
	minutes    []accountMinute
}
type accountStateKey struct{ host, account, pool string }
type accountDiagnostics struct {
	mu                           sync.Mutex
	hosts                        map[string]*accountHostTelemetry
	states                       map[accountStateKey]uint8
	lastSummary                  time.Time
	assessed, refused, uncovered uint64
}

func (c *Controller) receiveAccountMemory(id string, r store.AccountMemoryReport, now time.Time) {
	if r.Dropped > 0 {
		c.metrics.accountMemoryDropped.Add(float64(r.Dropped))
	}
	// The bounded wire decoder also validates in-process (embedded-agent) calls.
	// It cannot reach SQL, a machine sample, a throttle, or an error return.
	if len(r.Values) == 0 {
		return
	}
	values := map[store.BackendKind]*store.AccountMemory{}
	scopes := 0
	for kind, m := range r.Values {
		if kind != store.BackendDocker && kind != store.BackendPodman && kind != store.BackendProcess {
			continue
		}
		if !m.Valid() || m.ObservedAt.After(now) {
			c.metrics.accountMemoryDropped.Inc()
			continue
		}
		valid := true
		for _, p := range m.Ancestors {
			valid = valid && !p.ObservedAt.After(now)
		}
		scopes += 1 + len(m.Ancestors)
		if !valid || scopes > store.MaxAccountScopes {
			c.metrics.accountMemoryDropped.Inc()
			return
		}
		copy := *m
		copy.Ancestors = append([]store.AccountMemory(nil), m.Ancestors...)
		values[kind] = &copy
	}
	if len(values) == 0 {
		return
	}
	d := &c.accountDiagnostics
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.hosts == nil {
		d.hosts = map[string]*accountHostTelemetry{}
	}
	host := d.hosts[id]
	if host == nil {
		if len(d.hosts) >= accountHostLimit {
			c.metrics.accountMemoryDropped.Inc()
			return
		}
		host = &accountHostTelemetry{}
		d.hosts[id] = host
	}
	host.latest = values
	host.receivedAt = now
	cutoff := now.Truncate(time.Minute).Add(-accountWindow + time.Minute)
	kept := host.minutes[:0]
	for _, m := range host.minutes {
		if !m.at.Before(cutoff) && !m.at.After(now) {
			kept = append(kept, m)
		}
	}
	host.minutes = kept
	minute := now.Truncate(time.Minute)
	if len(host.minutes) == 0 || !host.minutes[len(host.minutes)-1].at.Equal(minute) {
		host.minutes = append(host.minutes, accountMinute{at: minute, peaks: map[string]AccountMemoryPeak{}})
	}
	bucket := &host.minutes[len(host.minutes)-1]
	for kind, m := range values {
		readings := append([]store.AccountMemory{*m}, m.Ancestors...)
		for _, reading := range readings {
			reading.Ancestors = nil
			key := string(kind) + "\x00" + reading.Cgroup
			old, ok := bucket.peaks[key]
			if !ok && len(bucket.peaks) >= store.MaxAccountScopes {
				continue
			}
			if !ok || reading.NonReclaimableMB() >= old.NonReclaimableMB {
				bucket.peaks[key] = AccountMemoryPeak{Backend: kind, Account: reading, NonReclaimableMB: reading.NonReclaimableMB()}
			}
		}
	}
}

func (c *Controller) accountMemoryView(id string, now time.Time) *AccountMemoryView {
	d := &c.accountDiagnostics
	d.mu.Lock()
	defer d.mu.Unlock()
	h := d.hosts[id]
	if h == nil {
		return nil
	}
	v := &AccountMemoryView{Latest: h.latest, ReceivedAt: h.receivedAt, WindowSeconds: int64(accountWindow / time.Second), RollingMax: []AccountMemoryPeak{}}
	allowed := map[string]bool{}
	for kind, m := range h.latest {
		allowed[string(kind)+"\x00"+m.Cgroup] = true
		for _, p := range m.Ancestors {
			allowed[string(kind)+"\x00"+p.Cgroup] = true
		}
	}
	peaks := map[string]AccountMemoryPeak{}
	for _, minute := range h.minutes {
		if now.Sub(minute.at) >= accountWindow || minute.at.After(now) {
			continue
		}
		v.RetainedMinutes++
		for key, p := range minute.peaks {
			if !allowed[key] || now.Sub(p.Account.ObservedAt) >= accountWindow {
				continue
			}
			old, ok := peaks[key]
			if !ok && len(peaks) >= store.MaxAccountScopes {
				continue
			}
			if !ok || p.NonReclaimableMB > old.NonReclaimableMB {
				peaks[key] = p
			}
		}
	}
	// Stable order keeps event frames quiet when no sample changed.
	for _, key := range slices.Sorted(maps.Keys(peaks)) {
		v.RollingMax = append(v.RollingMax, peaks[key])
	}
	return v
}

// Diagnostics are consumed only after placements have been applied and
// reconcileMu has been released. Values changing within a state do not log.
func (c *Controller) noteAccountChecks(checks []scheduler.AccountCheck, hosts []*store.Host, pools []*store.Pool, now time.Time) {
	liveHosts := map[string]bool{}
	livePools := map[string]bool{}
	for _, h := range hosts {
		if !h.Retired {
			liveHosts[h.ID] = true
		}
	}
	for _, p := range pools {
		livePools[p.ID] = true
	}
	d := &c.accountDiagnostics
	d.mu.Lock()
	for id := range d.hosts {
		if hosts != nil && !liveHosts[id] {
			delete(d.hosts, id)
		}
	}
	for key := range d.states {
		if hosts != nil && pools != nil && (!liveHosts[key.host] || !livePools[key.pool]) {
			delete(d.states, key)
		}
	}
	if d.states == nil {
		d.states = map[accountStateKey]uint8{}
	}
	var changed []scheduler.AccountCheck
	for _, check := range checks {
		if !liveHosts[check.Host] || !livePools[check.Pool] {
			continue
		}
		d.assessed++
		if check.WouldRefuse {
			d.refused++
			c.metrics.accountMemoryRefusals.WithLabelValues("shadow").Inc()
		}
		if !check.Covered {
			d.uncovered++
		}
		state := uint8(0)
		if check.WouldRefuse {
			state |= 1
		}
		if check.Fresh {
			state |= 2
		}
		if check.ChargeKnown {
			state |= 4
		}
		if check.Covered {
			state |= 8
		}
		key := accountStateKey{check.Host, check.Account, check.Pool}
		old, ok := d.states[key]
		if !ok && len(d.states) >= accountStateLimit {
			continue
		}
		if !ok || old != state {
			changed = append(changed, check)
			d.states[key] = state
		}
	}
	summary := c.cfg().Scheduler.AccountMemory == "shadow" && (d.lastSummary.IsZero() || now.Sub(d.lastSummary) >= time.Minute)
	assessed, refused, uncovered := d.assessed, d.refused, d.uncovered
	if summary {
		d.lastSummary = now
	}
	d.mu.Unlock()
	for _, check := range changed {
		c.log.Info("account memory shadow state changed", "host", check.Host, "account", check.Account, "pool", check.Pool, "would_refuse", check.WouldRefuse, "covered", check.Covered,
			"limit_mb", check.LimitMB, "non_reclaimable_mb", check.NonReclaimableMB, "margin_mb", check.MarginMB, "pending_mb", check.PendingMB, "runner_charge_mb", check.ChargeMB, "runner_charge_known", check.ChargeKnown, "fresh", check.Fresh, "machine_admitted", check.MachineAdmitted)
	}
	if summary {
		c.log.Info("account memory shadow summary", "assessed", assessed, "would_refuse", refused, "uncovered", uncovered)
	}
}

func (c *Controller) latestAccountMemory(id string) map[store.BackendKind]*store.AccountMemory {
	d := &c.accountDiagnostics
	d.mu.Lock()
	defer d.mu.Unlock()
	if h := d.hosts[id]; h != nil {
		return h.latest
	}
	return nil
}
func (c *Controller) forgetAccountMemory(id string) {
	d := &c.accountDiagnostics
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.hosts, id)
	for key := range d.states {
		if key.host == id {
			delete(d.states, key)
		}
	}
}
