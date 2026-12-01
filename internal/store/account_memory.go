package store

import (
	"bytes"
	"encoding/json"
	"io"
	"time"
)

// These bounds cover the supported user-manager ancestry without letting an
// optional report consume the heartbeat's decode or storage budget.
const (
	MaxAccountBytes  = 32 << 10
	MaxAccountScopes = 16
	MaxAccountPath   = 1024
)

type AccountMemoryReport struct {
	Values  map[BackendKind]*AccountMemory
	Dropped uint64
}

// UnmarshalJSON always succeeds: account telemetry cannot reject runner reports
// or response directives. Unsupported backends are skipped before typed decoding.
func (r *AccountMemoryReport) UnmarshalJSON(data []byte) error {
	*r = DecodeAccountMemory(data)
	return nil
}
func (r AccountMemoryReport) MarshalJSON() ([]byte, error) { return json.Marshal(r.Values) }

func DecodeAccountMemory(data []byte) AccountMemoryReport {
	var out AccountMemoryReport
	if len(data) == 0 || bytes.Equal(data, []byte("null")) {
		return out
	}
	drop := func() AccountMemoryReport { return AccountMemoryReport{Dropped: 1} }
	if len(data) > MaxAccountBytes {
		return drop()
	}
	d := json.NewDecoder(bytes.NewReader(data))
	tok, err := d.Token()
	if err != nil || tok != json.Delim('{') {
		return drop()
	}
	seen := map[string]bool{}
	scopes := 0
	for d.More() {
		tok, err = d.Token()
		if err != nil {
			return drop()
		}
		key, ok := tok.(string)
		if !ok || seen[key] || len(seen) >= 3 {
			return drop()
		}
		seen[key] = true
		var raw json.RawMessage
		if d.Decode(&raw) != nil {
			return drop()
		}
		kind := BackendKind(key)
		if kind != BackendDocker && kind != BackendPodman && kind != BackendProcess {
			continue
		}
		var m AccountMemory
		if json.Unmarshal(raw, &m) != nil || !m.Valid() {
			out.Dropped++
			continue
		}
		scopes += 1 + len(m.Ancestors)
		if scopes > MaxAccountScopes {
			return drop()
		}
		if out.Values == nil {
			out.Values = map[BackendKind]*AccountMemory{}
		}
		out.Values[kind] = &m
	}
	if _, err = d.Token(); err != nil {
		return drop()
	}
	if _, err = d.Token(); err != io.EOF {
		return drop()
	}
	return out
}

func serialisableAccountTime(t time.Time) bool {
	if t.IsZero() || t.Year() < 1 || t.Year() > 9999 {
		return false
	}
	_, err := t.MarshalJSON()
	return err == nil
}

// A flat wire type leaves ancestors raw until their count is bounded. A nested
// ancestor is discarded without recursively calling this decoder again.
func decodeAccountFlat(data []byte) (AccountMemory, json.RawMessage, bool) {
	var m AccountMemory
	if len(data) > MaxAccountBytes {
		return m, nil, false
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(data, &fields) != nil || len(fields) > 20 {
		return m, nil, false
	}
	for _, key := range []string{"cgroup", "limit_mb", "current_mb", "anon_mb", "shmem_mb", "file_mb", "file_dirty_mb", "file_writeback_mb", "active_file_mb", "inactive_file_mb", "slab_reclaimable_mb", "slab_unreclaimable_mb", "events_high", "events_max", "events_oom_kill", "pressure_full_avg10", "pressure_full_avg60", "observed_at"} {
		raw := fields[key]
		if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
			return m, nil, false
		}
	}
	type plain AccountMemory
	wire := struct {
		*plain
		Ancestors json.RawMessage `json:"ancestors"`
	}{plain: (*plain)(&m)}
	if json.Unmarshal(data, &wire) != nil || !m.validMeasurement() {
		return AccountMemory{}, nil, false
	}
	return m, wire.Ancestors, true
}

func (m *AccountMemory) UnmarshalJSON(data []byte) error {
	*m = AccountMemory{invalid: true}
	value, ancestors, ok := decodeAccountFlat(data)
	if !ok {
		return nil
	}
	if len(ancestors) > 0 && !bytes.Equal(ancestors, []byte("null")) {
		d := json.NewDecoder(bytes.NewReader(ancestors))
		tok, err := d.Token()
		if err != nil || tok != json.Delim('[') {
			return nil
		}
		for d.More() {
			if len(value.Ancestors) >= MaxAccountScopes-1 {
				return nil
			}
			var raw json.RawMessage
			if d.Decode(&raw) != nil {
				return nil
			}
			parent, nested, ok := decodeAccountFlat(raw)
			if !ok || (len(nested) > 0 && !bytes.Equal(nested, []byte("[]")) && !bytes.Equal(nested, []byte("null"))) {
				return nil
			}
			value.Ancestors = append(value.Ancestors, parent)
		}
		if _, err = d.Token(); err != nil {
			return nil
		}
	}
	if value.Valid() {
		*m = value
	}
	return nil
}
