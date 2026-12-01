package agent

import (
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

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
	var lowest int64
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
			reading := store.AccountMemory{Cgroup: cg, LimitMB: limit >> 20, CurrentMB: current >> 20}
			if current%(1<<20) != 0 {
				reading.CurrentMB++
			}
			limits = append(limits, reading)
			// For equal limits prefer the ancestor, whose usage includes siblings.
			if out == nil || limit <= lowest {
				lowest, out = limit, &reading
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
