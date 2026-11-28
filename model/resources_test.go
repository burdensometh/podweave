package model

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestResourcesFitsIsPerDimension(t *testing.T) {
	// A surplus of CPU must never cover a missing GPU dimension.
	capacity := Res(ResourceCPU, 8000, ResourceMemory, 1024, ResourceSlots, 4, "gpu", 0)
	need := Res(ResourceCPU, 100, ResourceMemory, 64, ResourceSlots, 1, "gpu", 1)
	if capacity.Fits(need) {
		t.Fatal("missing GPU was offset by spare CPU")
	}
	capacity["gpu"] = 1
	if !capacity.Fits(need) {
		t.Fatal("per-dimension fit should pass once the GPU is present")
	}
	// Dimensions absent from the requested vector impose no constraint.
	if !capacity.Fits(Res(ResourceCPU, 1)) {
		t.Fatal("absent dimensions must read as zero")
	}
}

func TestResourcesArithmeticAndRanking(t *testing.T) {
	a := Res(ResourceCPU, 10, "gpu", 2)
	b := Res(ResourceCPU, 4, ResourceMemory, 8)
	sum := a.Add(b)
	if sum.Get(ResourceCPU) != 14 || sum.Get("gpu") != 2 || sum.Get(ResourceMemory) != 8 {
		t.Fatalf("add across disjoint dimensions: %+v", sum)
	}
	diff := sum.Sub(b)
	if !diff.Equal(a) {
		t.Fatalf("sub did not restore original: %+v", diff)
	}
	clamped := Res(ResourceCPU, -3, "gpu", 5).Clamp()
	if clamped.Get(ResourceCPU) != 0 || clamped.Get("gpu") != 5 {
		t.Fatalf("clamp: %+v", clamped)
	}
	if got := CompareResources(Res("gpu", 1), Res(ResourceCPU, 100)); got >= 0 {
		t.Fatalf("lexicographic order must rank cpuMillis before gpu: %d", got)
	}
	if CompareResources(a, a.Clone()) != 0 {
		t.Fatal("equal vectors did not compare equal")
	}
	if !Res(ResourceCPU, 0).Equal(Res()) {
		t.Fatal("zero and empty vectors must be semantically equal")
	}
}

func TestResourcesMinCapsPerDimension(t *testing.T) {
	held := Res(ResourceCPU, 2000, ResourceMemory, 64).Min(Res(ResourceCPU, 500, "gpu", 9))
	want := Res(ResourceCPU, 500, ResourceMemory, 0, "gpu", 0)
	if !held.Equal(want) {
		t.Fatalf("min projection %+v want %+v", held, want)
	}
}

func TestResourcesWithinConfiguredDimensions(t *testing.T) {
	dimensions := []string{ResourceCPU, ResourceMemory, ResourceSlots, "gpu"}
	if err := Res(ResourceCPU, 1, "gpu", 1).Within(dimensions); err != nil {
		t.Fatalf("configured dimension rejected: %v", err)
	}
	if err := Res("fpga", 1).Within(dimensions); err == nil {
		t.Fatal("unknown dimension was accepted")
	}
	// Zero quantities for an unconfigured dimension are harmless.
	if err := Res("fpga", 0).Within(dimensions); err != nil {
		t.Fatalf("zero unknown dimension should be ignored: %v", err)
	}
}

func TestResourcesValidateRejectsNegativeAndOversize(t *testing.T) {
	if err := Res(ResourceCPU, -1).Validate(); err == nil {
		t.Fatal("negative quantity accepted")
	}
	if err := Res(ResourceCPU, MaxQuantity+1).Validate(); err == nil {
		t.Fatal("oversized quantity accepted")
	}
	if err := Res("bad name", 1).Validate(); err == nil {
		t.Fatal("invalid dimension name accepted")
	}
}

func TestResourcesJSONPreservesLegacyShape(t *testing.T) {
	// The frozen v1 on-disk shape must decode unchanged and re-encode with the
	// same key names, so checkpoint and WAL digests keep verifying.
	legacy := `{"cpuMillis":2000,"memoryBytes":134217728,"slots":1}`
	var r Resources
	if err := json.Unmarshal([]byte(legacy), &r); err != nil {
		t.Fatal(err)
	}
	if r.Get(ResourceCPU) != 2000 || r.Get(ResourceMemory) != 134217728 || r.Get(ResourceSlots) != 1 {
		t.Fatalf("legacy decode %+v", r)
	}
	out, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if string(out) != legacy {
		t.Fatalf("legacy re-encode changed shape: %s", out)
	}
	// New dimensions join the sorted object without disturbing legacy keys.
	withGPU := Res(ResourceCPU, 1, "gpu", 2)
	encoded, err := json.Marshal(withGPU)
	if err != nil {
		t.Fatal(err)
	}
	if string(encoded) != `{"cpuMillis":1,"gpu":2}` {
		t.Fatalf("unexpected extended encoding %s", encoded)
	}
	var empty Resources
	data, err := json.Marshal(empty)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "{}" {
		t.Fatalf("empty vector must encode as object, got %s", data)
	}
	if err := json.Unmarshal([]byte("null"), &empty); err != nil || empty == nil {
		t.Fatal("null must decode to an allocated empty vector")
	}
}

func TestResourcesJSONRejectsScalarFields(t *testing.T) {
	// Guard the legacy ledger against accidentally sending the old struct shape.
	var r Resources
	err := json.Unmarshal([]byte(`{"cpuMillis":"lots"}`), &r)
	if err == nil || !strings.Contains(err.Error(), "cannot unmarshal") {
		t.Fatalf("scalar resource value was accepted: %v", err)
	}
}

func TestPodSlotRuleOnlyAppliesWhenDimensionConfigured(t *testing.T) {
	withSlots := PodSpec{UID: "p", Namespace: "ns", Name: "p", Requests: Res(ResourceSlots, 2)}
	if err := withSlots.Validate(); err == nil {
		t.Fatal("pod requesting two slots should be invalid when slots are accounted")
	}
	withoutSlots := PodSpec{UID: "p", Namespace: "ns", Name: "p", Requests: Res("gpu", 1)}
	if err := withoutSlots.Validate(); err != nil {
		t.Fatalf("a dimension set without slots should not impose the slot rule: %v", err)
	}
}

func TestNodeAndPodSameAsSemanticEquality(t *testing.T) {
	n1 := NodeRecord{UID: "n", Name: "n", Zone: "z", Ready: true, Allocatable: Res(ResourceCPU, 1)}
	n2 := n1.Clone()
	if !n1.SameAs(n2) {
		t.Fatal("cloned node must be semantically equal")
	}
	n2.Allocatable["gpu"] = 1
	if n1.SameAs(n2) {
		t.Fatal("added dimension must differ")
	}
	p1 := PodSpec{UID: "p", Namespace: "ns", Name: "p", Requests: Res(ResourceCPU, 1), Labels: Selector{"app": "x"}}
	p2 := p1.Clone()
	if !p1.SameAs(p2) {
		t.Fatal("cloned pod must be semantically equal")
	}
	p2.Priority = 5
	if p1.SameAs(p2) {
		t.Fatal("priority change must differ")
	}
}
