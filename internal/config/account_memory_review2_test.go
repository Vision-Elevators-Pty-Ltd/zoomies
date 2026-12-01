package config

import "testing"

func TestAccountEnforcementIsUnavailableUntilShadowIsCalibrated(t *testing.T) {
	c := Default()
	c.Scheduler.AccountMemory = "enforce"
	if !hasCode(c.Validate(), "scheduler.account_memory") {
		t.Fatal("enforce is accepted")
	}
	for _, s := range Settings() {
		if s.Key == "scheduler.account_memory" {
			for _, v := range s.Choices {
				if v == "enforce" {
					t.Fatal("UI offers enforce")
				}
			}
		}
	}
}
