package model

import (
	"testing"
	"time"
)

func TestHealthLeaseExpiry(t *testing.T) {
	base := time.Unix(1000, 0).UTC()
	cases := []struct {
		name string
		node NodeRecord
		now  time.Time
		want bool
	}{
		{"no lease never expires", NodeRecord{Ready: true}, base.Add(time.Hour), false},
		{"lease without heartbeat is expired", NodeRecord{HealthLeaseMS: 1000}, base, true},
		{"within deadline", NodeRecord{HealthLeaseMS: 1000, LastHealthAt: base}, base.Add(999 * time.Millisecond), false},
		{"at deadline counts as expired", NodeRecord{HealthLeaseMS: 1000, LastHealthAt: base}, base.Add(time.Second), true},
		{"past deadline", NodeRecord{HealthLeaseMS: 1000, LastHealthAt: base}, base.Add(2 * time.Second), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.node.HealthLeaseExpired(tc.now); got != tc.want {
				t.Fatalf("HealthLeaseExpired = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestHealthyAndEligibleAt(t *testing.T) {
	now := time.Unix(2000, 0).UTC()
	pod := PodSpec{UID: "p", Requests: Vector{Slots: 1}}
	expired := NodeRecord{UID: "n", Name: "n", Zone: "z", Ready: true, HealthLeaseMS: 1000, LastHealthAt: now.Add(-2 * time.Second)}
	if expired.HealthyAt(now) || expired.EligibleAt(pod, now) {
		t.Fatal("expired leased node must be neither healthy nor eligible")
	}
	healthy := expired
	healthy.LastHealthAt = now
	if !healthy.HealthyAt(now) || !healthy.EligibleAt(pod, now) {
		t.Fatal("leased node inside its deadline should be healthy and eligible")
	}
	cordoned := healthy
	cordoned.CordonVersion = 7
	if cordoned.EligibleAt(pod, now) {
		t.Fatal("cordoned node must stay ineligible even with a fresh lease")
	}
	legacy := NodeRecord{UID: "old", Name: "old", Zone: "z", Ready: true}
	if !legacy.EligibleAt(pod, now) {
		t.Fatal("legacy node without a lease follows the Ready-only rule")
	}
}

func TestNodeHealthLeaseValidation(t *testing.T) {
	good := NodeRecord{UID: "n", Name: "n", Zone: "z", HealthLeaseMS: 3600000}
	if err := good.Validate(); err != nil {
		t.Fatalf("valid lease rejected: %v", err)
	}
	bad := good
	bad.HealthLeaseMS = 3600001
	if err := bad.Validate(); err == nil {
		t.Fatal("lease beyond one hour accepted")
	}
}
