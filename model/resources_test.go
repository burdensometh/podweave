package model

import "testing"

func TestPDBFloorRoundsPercentageUpByExpectedReplicas(t *testing.T) {
	cases := []struct {
		percent  int
		replicas int
		floor    int
	}{
		{50, 3, 2},
		{50, 4, 2},
		{33, 3, 1},
		{34, 3, 2},
		{100, 5, 5},
		{1, 1, 1},
		{1, 100, 1},
		{99, 1, 1},
		{100, 100000, 100000},
	}
	for _, c := range cases {
		p := PDB{UID: "p", Name: "p", Namespace: "ns", Selector: Selector{"app": "x"},
			MinAvailablePercent: c.percent, ExpectedReplicas: c.replicas}
		if err := p.Validate(); err != nil {
			t.Fatalf("%d%% of %d rejected: %v", c.percent, c.replicas, err)
		}
		if got := p.Floor(); got != c.floor {
			t.Fatalf("%d%% of %d = %d, want %d", c.percent, c.replicas, got, c.floor)
		}
	}
}

func TestPDBAbsoluteAndPercentageAreMutuallyExclusive(t *testing.T) {
	base := PDB{UID: "p", Name: "p", Namespace: "ns", Selector: Selector{"app": "x"}}
	absolute := base
	absolute.MinAvailable = 2
	if err := absolute.Validate(); err != nil || absolute.Floor() != 2 {
		t.Fatalf("absolute budget %v floor %d", err, absolute.Floor())
	}
	both := base
	both.MinAvailable, both.MinAvailablePercent, both.ExpectedReplicas = 2, 50, 4
	if err := both.Validate(); err == nil {
		t.Fatal("mixed absolute and percentage budget was accepted")
	}
	orphanReplicas := base
	orphanReplicas.ExpectedReplicas = 4
	if err := orphanReplicas.Validate(); err == nil {
		t.Fatal("expectedReplicas without a percent was accepted")
	}
	noReplicas := base
	noReplicas.MinAvailablePercent = 50
	if err := noReplicas.Validate(); err == nil {
		t.Fatal("percentage without expectedReplicas was accepted")
	}
	outOfRange := base
	outOfRange.MinAvailablePercent, outOfRange.ExpectedReplicas = 101, 4
	if err := outOfRange.Validate(); err == nil {
		t.Fatal("percentage above 100 was accepted")
	}
}

func TestBudgetEvidenceKeepsRoundedFloorAndInputs(t *testing.T) {
	row := BudgetCheck{UID: "p", Version: 7, MinAvailable: 2, Ready: 3, Held: 0, New: 1,
		MinAvailablePercent: 50, ExpectedReplicas: 3}
	if err := row.Validate(); err != nil || !row.Allows() {
		t.Fatalf("valid percentage evidence rejected: %v", err)
	}
	// A stored row keeps the decision-time inputs and floor together, so a later
	// change to the budget's replicas cannot make the receipt fail replay.
	frozen := row
	frozen.ExpectedReplicas = 3
	if err := frozen.Validate(); err != nil {
		t.Fatalf("frozen decision-time evidence rejected: %v", err)
	}
	mismatch := row
	mismatch.MinAvailable = 1
	if err := mismatch.Validate(); err == nil {
		t.Fatal("evidence whose floor disagrees with its inputs was accepted")
	}
	absolute := BudgetCheck{UID: "p", Version: 7, MinAvailable: 2, Ready: 3, New: 1}
	if err := absolute.Validate(); err != nil {
		t.Fatalf("absolute evidence rejected: %v", err)
	}
	orphan := absolute
	orphan.ExpectedReplicas = 3
	if err := orphan.Validate(); err == nil {
		t.Fatal("absolute evidence carrying replica inputs was accepted")
	}
}
