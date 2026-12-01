package agent

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eyupio/zoomies/internal/backend"
	"github.com/eyupio/zoomies/internal/store"
)

func accountFiles(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name := range files {
		if strings.HasSuffix(name, "memory.current") {
			dir := strings.TrimSuffix(name, "memory.current")
			for file, value := range map[string]string{"memory.stat": "anon 0\nshmem 0\nfile 0\nfile_dirty 0\nfile_writeback 0\nactive_file 0\ninactive_file 0\nslab_reclaimable 0\nslab_unreclaimable 0\n", "memory.events": "high 0\nmax 0\noom_kill 0\n", "memory.pressure": "full avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"} {
				if _, ok := files[dir+file]; !ok {
					files[dir+file] = value
				}
			}
		}
	}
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
		{"ancestor high retained", "max", "49392123904", "45097156608", "max", "4194304", 47104, 4, "/account/runners"},
		{"ancestor max wins", "max", "max", "max", "8388608", "4194304", 8, 7, "/account"},
		{"equal limits retain child and ancestor", "8388608", "max", "8388608", "max", "4194304", 8, 4, "/account/runners"},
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

func TestAccountDetailsKeepCachePressureAndEventsAtEveryLimit(t *testing.T) {
	root := accountFiles(t, map[string]string{
		"sys/fs/cgroup/account/memory.high": "45097156608", "sys/fs/cgroup/account/memory.max": "49392123904", "sys/fs/cgroup/account/memory.current": "44023414784",
		"sys/fs/cgroup/account/memory.stat":     "anon 10485760\nshmem 2097152\nfile 31457280\nfile_dirty 1048576\nfile_writeback 2097152\nactive_file 10485760\ninactive_file 20971520\nslab_reclaimable 4194304\nslab_unreclaimable 1048576\n",
		"sys/fs/cgroup/account/memory.events":   "high 12\nmax 3\noom_kill 2\n",
		"sys/fs/cgroup/account/memory.pressure": "some avg10=5.00 avg60=3.00 avg300=0.00 total=10\nfull avg10=2.50 avg60=1.25 avg300=0.00 total=3\n",
	})
	got := readAccountMemory(root, "/account")
	if got == nil || got.AnonMB != 10 || got.ShmemMB != 2 || got.FileMB != 30 || got.FileDirtyMB != 1 || got.FileWritebackMB != 2 || got.ActiveFileMB != 10 || got.InactiveFileMB != 20 || got.SlabReclaimableMB != 4 || got.SlabUnreclaimableMB != 1 || got.EventsHigh != 12 || got.EventsMax != 3 || got.EventsOOMKill != 2 || got.PressureFullAvg10 != 2.5 || got.PressureFullAvg60 != 1.25 || got.ObservedAt.IsZero() {
		t.Fatalf("telemetry %+v", got)
	}
	for _, file := range []string{"memory.stat", "memory.events", "memory.pressure"} {
		full := filepath.Join(root, "sys/fs/cgroup/account", file)
		old, err := os.ReadFile(full)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(full, []byte("invalid"), 0600); err != nil {
			t.Fatal(err)
		}
		if readAccountMemory(root, "/account") != nil {
			t.Fatalf("invalid %s reported as zero", file)
		}
		if err = os.WriteFile(full, old, 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDefaultAccountDiscoveryNeverReadsWorkingDirectory(t *testing.T) {
	const base = "sys/fs/cgroup/user.slice/user-1002.slice/"
	root := accountFiles(t, map[string]string{base + "user@1002.service/memory.high": "max", base + "memory.high": "1048576", base + "memory.current": "0"})
	t.Chdir(root)
	infos := []backend.Info{{Available: true, Kind: store.BackendDocker, Rootless: true, CgroupDriver: "systemd", Endpoint: "unix:///run/user/1002/docker.sock"}}
	if got := sampleAccountMemory(infos, ""); got != nil {
		t.Fatalf("production discovery read relative files: %+v", got)
	}
}

func TestCapturedCINL03CgroupTreeMatchesRunnerAccounts(t *testing.T) {
	raw, err := os.ReadFile("testdata/ci-nl-03-cgroups.json")
	if err != nil {
		t.Fatal(err)
	}
	var captured struct {
		Files     map[string]string
		Processes []struct {
			UID, PID     int
			Role, Cgroup string
		}
	}
	if err = json.Unmarshal(raw, &captured); err != nil {
		t.Fatal(err)
	}
	root := accountFiles(t, captured.Files)
	for _, uid := range []int{1001, 1002, 1003} {
		infos := []backend.Info{{Available: true, Kind: store.BackendDocker, Rootless: true, CgroupDriver: "systemd", Endpoint: fmt.Sprintf("unix:///run/user/%d/docker.sock", uid)}}
		m := sampleAccountMemory(infos, root)[store.BackendDocker]
		account := fmt.Sprintf("/user.slice/user-%d.slice", uid)
		if m == nil || m.Cgroup != account || m.LimitMB != 43008 || len(m.Ancestors) != 1 || m.Ancestors[0].Cgroup != "/user.slice" || m.Ancestors[0].LimitMB != 49152 {
			t.Fatalf("uid %d captured discovery: %+v", uid, m)
		}
		for _, p := range captured.Processes {
			if p.UID != uid {
				continue
			}
			proc, err := os.ReadFile(filepath.Join(root, "proc", fmt.Sprint(p.PID), "cgroup"))
			if err != nil || string(proc) != p.Cgroup {
				t.Fatalf("captured proc cgroup missing: %v", err)
			}
			if p.Role == "agent" && !strings.Contains(p.Cgroup, "/system.slice/") {
				t.Fatal("fixture lost agent/runner separation")
			}
			if p.Role == "container" && !strings.Contains(p.Cgroup, account+"/user@") {
				t.Fatal("runner not below sampled account")
			}
		}
	}
}

func TestStalledAccountSamplerCannotDelayHeartbeatsOrSpawnDuplicateWorkers(t *testing.T) {
	a, _, _, _ := newAgent(t, 2)
	entered, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	a.opts.SampleAccountMemory = func([]backend.Info) map[store.BackendKind]*store.AccountMemory {
		calls.Add(1)
		close(entered)
		<-release
		close(finished)
		return nil
	}
	infos := []backend.Info{{Available: true, Kind: store.BackendDocker, Endpoint: "unix:///run/user/1002/docker.sock"}}
	start := time.Now()
	a.accountUsage(t.Context(), infos)
	<-entered
	for range 100 {
		a.accountUsage(t.Context(), infos)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Errorf("optional sampler blocked heartbeat for %v", elapsed)
	}
	if calls.Load() != 1 {
		t.Errorf("stalled worker duplicated %d times", calls.Load())
	}
	close(release)
	<-finished
}
