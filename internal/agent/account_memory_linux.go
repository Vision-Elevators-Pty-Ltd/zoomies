package agent

import "syscall"

func accountCgroupV2(dir string) bool {
	var stat syscall.Statfs_t
	return syscall.Statfs(dir, &stat) == nil && stat.Type == 0x63677270
}
