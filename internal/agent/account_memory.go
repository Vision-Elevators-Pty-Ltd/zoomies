package agent

import (
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/eyupio/zoomies/internal/backend"
	"github.com/eyupio/zoomies/internal/store"
)

var accountSocketUID = regexp.MustCompile(`^/run/user/([0-9]+)/(?:docker\.sock|podman/podman\.sock)$`)

// sampleAccountMemory reads the subtree shared by this agent's runners, never
// the agent's service limit for containers created as its siblings. A rootless
// systemd daemon places runner scopes and shared DinD slices under the user's
// manager; a process runner inherits the agent's own cgroup. A remote daemon,
// custom socket or a cgroup namespace hiding that subtree cannot be measured.
func sampleAccountMemory(infos []backend.Info, root string) map[store.BackendKind]*store.AccountMemory {
	var out map[store.BackendKind]*store.AccountMemory
	for _, info := range infos {
		if !info.Available {
			continue
		}
		var subtree string
		if info.Kind == store.BackendProcess {
			raw, err := os.ReadFile(filepath.Join(root, "proc/self/cgroup"))
			if err != nil {
				continue
			}
			for _, line := range strings.Split(string(raw), "\n") {
				if strings.HasPrefix(line, "0::/") {
					subtree = strings.TrimPrefix(line, "0::")
				}
			}
		} else {
			socket := strings.TrimPrefix(info.Endpoint, "unix://")
			uid := accountSocketUID.FindStringSubmatch(socket)
			if !info.Rootless || info.CgroupDriver != "systemd" || uid == nil {
				continue
			}
			subtree = "/user.slice/user-" + uid[1] + ".slice/user@" + uid[1] + ".service"
		}
		if subtree == "" {
			continue
		}
		if m := readAccountMemory(root, subtree); m != nil {
			if out == nil {
				out = map[store.BackendKind]*store.AccountMemory{}
			}
			out[info.Kind] = m
		}
	}
	return out
}

// readAccountMemory walks only the common runner subtree and its ancestors:
// a runner's individual memory.max is its size, not its account's ceiling.
// Round limits down and usage up so a fractional MiB never creates headroom.
func readAccountMemory(root, subtree string) *store.AccountMemory {
	if !strings.HasPrefix(subtree, "/") || path.Clean(subtree) != subtree {
		return nil
	}
	var limits []store.AccountMemory
	observedAt := time.Now()
	var out *store.AccountMemory
	for cg := subtree; ; cg = path.Dir(cg) {
		dir := filepath.Join(root, "sys/fs/cgroup", cg)
		if _, err := os.Stat(dir); err != nil {
			return nil
		}
		var limit int64
		finite := false
		for _, name := range []string{"memory.high", "memory.max"} {
			raw, err := os.ReadFile(filepath.Join(dir, name))
			if os.IsNotExist(err) {
				continue
			}
			if err != nil {
				return nil
			}
			value := strings.TrimSpace(string(raw))
			if value == "max" {
				continue
			}
			n, err := strconv.ParseInt(value, 10, 64)
			if err != nil || n < 0 {
				return nil
			}
			if !finite || n < limit {
				limit, finite = n, true
			}
		}
		if finite {
			raw, err := os.ReadFile(filepath.Join(dir, "memory.current"))
			if err != nil {
				return nil
			}
			current, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
			if err != nil || current < 0 {
				return nil
			}
			reading := store.AccountMemory{Cgroup: cg, LimitMB: limit >> 20, CurrentMB: current >> 20, ObservedAt: observedAt}
			if current%(1<<20) != 0 {
				reading.CurrentMB++
			}
			if !readAccountDetails(dir, &reading) {
				return nil
			}
			limits = append(limits, reading)
			// Keep the nearest finite group and every limiting ancestor. A
			// smaller numeric parent must not hide a child's usage or scope.
			if out == nil {
				out = &reading
			}

		}
		if cg == "/" {
			break
		}
	}
	if out != nil {
		for _, parent := range limits {
			if parent.Cgroup != out.Cgroup && (parent.Cgroup == "/" || strings.HasPrefix(out.Cgroup, parent.Cgroup+"/")) {
				out.Ancestors = append(out.Ancestors, parent)
			}
		}
	}
	return out
}

// Missing fields are unmeasured, including kernels without PSI. Never invent
// zero pressure or zero cache for a partially readable cgroup.
func readAccountDetails(dir string, m *store.AccountMemory) bool {
	readPairs := func(name string) (map[string]uint64, bool) {
		raw, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return nil, false
		}
		out := map[string]uint64{}
		for _, line := range strings.Split(string(raw), "\n") {
			f := strings.Fields(line)
			if len(f) != 2 {
				continue
			}
			n, err := strconv.ParseUint(f[1], 10, 63)
			if err != nil {
				return nil, false
			}
			out[f[0]] = n
		}
		return out, true
	}
	stat, ok := readPairs("memory.stat")
	if !ok {
		return false
	}
	for key, dest := range map[string]*int64{"anon": &m.AnonMB, "shmem": &m.ShmemMB, "file": &m.FileMB, "file_dirty": &m.FileDirtyMB, "file_writeback": &m.FileWritebackMB, "active_file": &m.ActiveFileMB, "inactive_file": &m.InactiveFileMB, "slab_reclaimable": &m.SlabReclaimableMB, "slab_unreclaimable": &m.SlabUnreclaimableMB} {
		n, ok := stat[key]
		if !ok {
			return false
		}
		// Round reclaimable counters down, so subtraction cannot invent room.
		*dest = int64(n) >> 20
		if (key == "file_dirty" || key == "file_writeback") && n%(1<<20) != 0 {
			*dest++
		}
	}
	events, ok := readPairs("memory.events")
	if !ok {
		return false
	}
	for key, dest := range map[string]*uint64{"high": &m.EventsHigh, "max": &m.EventsMax, "oom_kill": &m.EventsOOMKill} {
		n, ok := events[key]
		if !ok {
			return false
		}
		*dest = n
	}
	raw, err := os.ReadFile(filepath.Join(dir, "memory.pressure"))
	if err != nil {
		return false
	}
	for _, line := range strings.Split(string(raw), "\n") {
		f := strings.Fields(line)
		if len(f) == 0 || f[0] != "full" {
			continue
		}
		values := map[string]string{}
		for _, v := range f[1:] {
			key, value, ok := strings.Cut(v, "=")
			if ok {
				values[key] = value
			}
		}
		m.PressureFullAvg10, err = strconv.ParseFloat(values["avg10"], 64)
		if err != nil {
			return false
		}
		m.PressureFullAvg60, err = strconv.ParseFloat(values["avg60"], 64)
		return err == nil && m.Valid()
	}
	return false
}
