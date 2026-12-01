//go:build !linux

package agent

func accountCgroupV2(string) bool { return false }
