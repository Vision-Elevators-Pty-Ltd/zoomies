package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/eyupio/zoomies/internal/agent"
	"github.com/eyupio/zoomies/internal/store"
)

// Remove the optional member before the ordinary decoder sees it. RawMessage
// alone still lets encoding/json's document-wide nesting limit reject a beat.
// This scan is iterative, linear in the existing bounded HTTP body, and never
// allocates a tree for account data that exceeds its own depth/byte budget.
func decodeHeartbeat(w http.ResponseWriter, r *http.Request, req *agent.HeartbeatRequest) bool {
	if ct := r.Header.Get("Content-Type"); ct != "" && !isJSONContentType(ct) {
		badRequest(w, "this endpoint takes a JSON body; send Content-Type: application/json")
		return false
	}
	data, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			payloadTooLarge(w, fmt.Sprintf("the request body is larger than the %d byte limit", maxErr.Limit))
		} else {
			badRequest(w, "could not read the heartbeat body")
		}
		return false
	}
	var top, legacy *store.AccountMemoryReport
	clean := data
	if p := heartbeatSpace(data, 0); p < len(data) && data[p] == '{' {
		var ok bool
		clean, top, legacy, ok = stripHeartbeatAccounts(data, true)
		if !ok {
			badRequest(w, "the request body is not valid JSON for this endpoint")
			return false
		}
	}
	copy := r.Clone(r.Context())
	copy.Body = io.NopCloser(bytes.NewReader(clean))
	if !decodeLenient(w, copy, req) {
		return false
	}
	req.AccountMemory = top
	if top == nil {
		req.AccountMemory = legacy
	} else if legacy != nil {
		req.AccountMemory.Dropped += legacy.Dropped
	}
	return true
}

func heartbeatSpace(b []byte, p int) int {
	for p < len(b) && (b[p] == ' ' || b[p] == '\n' || b[p] == '\r' || b[p] == '\t') {
		p++
	}
	return p
}
func heartbeatStringEnd(b []byte, p int) (int, bool) {
	if p >= len(b) || b[p] != '"' {
		return p, false
	}
	for p++; p < len(b); p++ {
		if b[p] == '\\' {
			p++
			continue
		}
		if b[p] == '"' {
			return p + 1, true
		}
	}
	return p, false
}
func heartbeatValueEnd(b []byte, p int) (end, maximum int, ok bool) {
	if p >= len(b) {
		return p, 0, false
	}
	if b[p] == '"' {
		end, ok = heartbeatStringEnd(b, p)
		return end, 0, ok
	}
	if b[p] != '{' && b[p] != '[' {
		end = p
		for end < len(b) && b[end] != ',' && b[end] != '}' {
			end++
		}
		return end, 0, end > p
	}
	depth := 0
	for end = p; end < len(b); end++ {
		switch b[end] {
		case '"':
			next, valid := heartbeatStringEnd(b, end)
			if !valid {
				return end, maximum, false
			}
			end = next - 1
		case '{', '[':
			depth++
			maximum = max(maximum, depth)
		case '}', ']':
			depth--
			if depth == 0 {
				return end + 1, maximum, true
			}
		}
	}
	return end, maximum, false
}
func stripHeartbeatAccounts(data []byte, withUsage bool) ([]byte, *store.AccountMemoryReport, *store.AccountMemoryReport, bool) {
	p := heartbeatSpace(data, 0)
	if p >= len(data) || data[p] != '{' {
		return nil, nil, nil, false
	}
	p++
	out := []byte{'{'}
	var top, legacy *store.AccountMemoryReport
	first := true
	for {
		p = heartbeatSpace(data, p)
		if p < len(data) && data[p] == '}' {
			p++
			break
		}
		start := p
		end, ok := heartbeatStringEnd(data, p)
		if !ok {
			return nil, nil, nil, false
		}
		var key string
		if json.Unmarshal(data[p:end], &key) != nil {
			return nil, nil, nil, false
		}
		p = heartbeatSpace(data, end)
		if p >= len(data) || data[p] != ':' {
			return nil, nil, nil, false
		}
		p = heartbeatSpace(data, p+1)
		valueStart := p
		end, depth, ok := heartbeatValueEnd(data, p)
		if !ok {
			return nil, nil, nil, false
		}
		value := data[valueStart:end]
		if strings.EqualFold(key, "account_memory") {
			report := store.AccountMemoryReport{Dropped: 1}
			if len(value) <= store.MaxAccountBytes && depth <= 4 {
				report = store.DecodeAccountMemory(value)
			}
			top = &report
		} else {
			if withUsage && strings.EqualFold(key, "usage") && len(value) > 0 && value[0] == '{' {
				var nested *store.AccountMemoryReport
				value, nested, _, ok = stripHeartbeatAccounts(value, false)
				if !ok {
					return nil, nil, nil, false
				}
				legacy = nested
			}
			if !first {
				out = append(out, ',')
			}
			first = false
			out = append(out, data[start:valueStart]...)
			out = append(out, value...)
		}
		p = heartbeatSpace(data, end)
		if p >= len(data) {
			return nil, nil, nil, false
		}
		if data[p] == '}' {
			p++
			break
		}
		if data[p] != ',' {
			return nil, nil, nil, false
		}
		p++
		// A trailing comma in the ordinary envelope is still malformed JSON.
		if next := heartbeatSpace(data, p); next >= len(data) || data[next] == '}' {
			return nil, nil, nil, false
		}
	}
	out = append(out, '}')
	return out, top, legacy, heartbeatSpace(data, p) == len(data)
}
