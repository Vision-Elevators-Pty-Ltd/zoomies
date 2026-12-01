package agent

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/eyupio/zoomies/internal/backend"
	"github.com/eyupio/zoomies/internal/store"
)

func accountFiles(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, contents := range files {
		name = filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(name), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func TestAccountMeasurementUsesTheTightestThrottleOrKillLimitAndItsOwnUsage(t *testing.T) {
	const base = "sys/fs/cgroup/"
	for _, tc := range []struct {
		name, high, maximum, parentHigh, parentMax, current string
		wantLimit, wantCurrent                              int64
		wantPath                                            string
	}{
		{"high throttles before max", "45097156608", "49392123904", "max", "max", "4194304", 43008, 4, "/account/runners"},
		{"max tighter than high", "10485760", "8388608", "max", "max", "4194304", 8, 4, "/account/runners"},
		{"ancestor high wins", "max", "49392123904", "45097156608", "max", "4194304", 43008, 7, "/account"},
		{"ancestor max wins", "max", "max", "max", "8388608", "4194304", 8, 7, "/account"},
		{"equal limits use ancestor usage", "8388608", "max", "8388608", "max", "4194304", 8, 7, "/account"},
		{"usage may exceed high", "2097152", "max", "max", "max", "4194304", 2, 4, "/account/runners"},
		{"round conservatively", "3145727", "max", "max", "max", "1048577", 2, 2, "/account/runners"},
		{"zero high leaves no room", "0", "max", "max", "max", "0", 0, 0, "/account/runners"},
		{"unlimited", "max", "max", "max", "max", "4194304", 0, 0, ""},
		{"invalid high is unmeasured", "broken", "max", "max", "max", "4194304", 0, 0, ""},
		{"invalid usage is unmeasured", "8388608", "max", "max", "max", "-1", 0, 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := accountFiles(t, map[string]string{
				base + "account/runners/memory.high": tc.high, base + "account/runners/memory.max": tc.maximum,
				base + "account/runners/memory.current": tc.current,
				base + "account/memory.high":            tc.parentHigh, base + "account/memory.max": tc.parentMax, base + "account/memory.current": "7340032",
			})
			got := readAccountMemory(root, "/account/runners")
			if tc.wantPath == "" {
				if got != nil {
					t.Fatalf("measurement = %+v, want absent", got)
				}
				return
			}
			if got == nil || got.Cgroup != tc.wantPath || got.LimitMB != tc.wantLimit || got.CurrentMB != tc.wantCurrent {
				t.Fatalf("measurement = %+v, want %s limit %d current %d", got, tc.wantPath, tc.wantLimit, tc.wantCurrent)
			}
		})
	}
}

func TestAccountDiscoveryMeasuresRunnerSiblingsInsteadOfTheAgentService(t *testing.T) {
	const account = "sys/fs/cgroup/user.slice/user-1002.slice/"
	const manager = account + "user@1002.service/"
	root := accountFiles(t, map[string]string{
		"proc/self/cgroup": "0::/system.slice/agent.service\n",
		"sys/fs/cgroup/system.slice/agent.service/memory.high":    "1048576",
		"sys/fs/cgroup/system.slice/agent.service/memory.current": "0",
		account + "memory.high":                                   "45097156608", account + "memory.max": "49392123904", account + "memory.current": "10485760",
		manager + "memory.high": "max", manager + "memory.max": "max",
	})
	for _, tc := range []struct {
		name  string
		infos []backend.Info
		want  string
	}{
		{"rootless Docker", []backend.Info{{Available: true, Kind: store.BackendDocker, Rootless: true, CgroupDriver: "systemd", Endpoint: "unix:///run/user/1002/docker.sock"}}, "/user.slice/user-1002.slice"},
		{"rootless Podman", []backend.Info{{Available: true, Kind: store.BackendPodman, Rootless: true, CgroupDriver: "systemd", Endpoint: "unix:///run/user/1002/podman/podman.sock"}}, "/user.slice/user-1002.slice"},
		{"process inherits agent", []backend.Info{{Available: true, Kind: store.BackendProcess}}, "/system.slice/agent.service"},
		{"rootful runners are not agent children", []backend.Info{{Available: true, Kind: store.BackendDocker, Endpoint: "unix:///var/run/docker.sock"}}, ""},
		{"remote daemon", []backend.Info{{Available: true, Kind: store.BackendDocker, Rootless: true, Endpoint: "tcp://other:2375"}}, ""},
		{"unknown driver", []backend.Info{{Available: true, Kind: store.BackendDocker, Rootless: true, Endpoint: "unix:///run/user/1002/docker.sock"}}, ""},
		{"custom cgroupfs layout", []backend.Info{{Available: true, Kind: store.BackendDocker, Rootless: true, CgroupDriver: "cgroupfs", Endpoint: "unix:///run/user/1002/docker.sock"}}, ""},
		{"different backends keep their own measurements", []backend.Info{{Available: true, Kind: store.BackendProcess}, {Available: true, Kind: store.BackendDocker, Rootless: true, CgroupDriver: "systemd", Endpoint: "unix:///run/user/1002/docker.sock"}}, "/system.slice/agent.service"},
		{"unavailable backend", []backend.Info{{Kind: store.BackendProcess}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := sampleAccountMemory(tc.infos, root)
			kind := tc.infos[0].Kind
			if tc.want == "" {
				if got != nil {
					t.Fatalf("measurement = %+v, want absent", got)
				}
				return
			}
			if len(tc.infos) == 2 && got[store.BackendDocker] == nil {
				t.Fatal("container account lost beside process backend")
			}
			if got[kind] == nil || got[kind].Cgroup != tc.want {
				t.Fatalf("measurement = %+v, want %s", got, tc.want)
			}
		})
	}
}

func TestUnreadableOrHiddenCgroupIsNotReportedAsUnlimitedOrIdle(t *testing.T) {
	for _, files := range []map[string]string{
		{},
		{"sys/fs/cgroup/account/memory.high": "1048576"},
		{"sys/fs/cgroup/account/memory.high": "1048576", "sys/fs/cgroup/account/memory.current": "not a number"},
	} {
		if got := readAccountMemory(accountFiles(t, files), "/account"); got != nil {
			t.Fatalf("unreadable cgroup became %+v", got)
		}
	}
}

func TestAReportedAccountRetainsFiniteSharedAncestorLimits(t *testing.T) {
	root := accountFiles(t, map[string]string{
		"sys/fs/cgroup/user.slice/user-1002.slice/memory.high":    "45097156608",
		"sys/fs/cgroup/user.slice/user-1002.slice/memory.max":     "49392123904",
		"sys/fs/cgroup/user.slice/user-1002.slice/memory.current": "10485760",
		"sys/fs/cgroup/user.slice/memory.high":                    "51539607552",
		"sys/fs/cgroup/user.slice/memory.max":                     "55834574848",
		"sys/fs/cgroup/user.slice/memory.current":                 "41943040",
	})
	got := readAccountMemory(root, "/user.slice/user-1002.slice")
	if got == nil || got.LimitMB != 43008 || got.CurrentMB != 10 || len(got.Ancestors) != 1 {
		t.Fatalf("account = %+v", got)
	}
	parent := got.Ancestors[0]
	if parent.Cgroup != "/user.slice" || parent.LimitMB != 49152 || parent.CurrentMB != 40 {
		t.Fatalf("parent = %+v", parent)
	}
	if !got.Valid() {
		t.Fatal("agent produced a reading the controller refuses")
	}
}
