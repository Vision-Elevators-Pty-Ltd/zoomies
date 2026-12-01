package store

import "testing"

func BenchmarkHostUsageMachineScan(b *testing.B) {
	raw := `{"cpu_percent":3,"memory_available_mb":1024,"sampled_at":"2026-01-01T00:00:00Z"}`
	var u HostUsage
	if err := u.Scan(raw); err != nil || u.CPUPercent == nil || *u.CPUPercent != 3 || u.MemoryAvailableMB == nil || *u.MemoryAvailableMB != 1024 {
		b.Fatalf("fixture is not machine telemetry: %+v %v", u, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var value HostUsage
		if err := value.Scan(raw); err != nil {
			b.Fatal(err)
		}
	}
}
