package state

import (
	"testing"

	"podweave/model"
)

// TestValidateRejectsPartialGangPublication proves the invariant that a group is
// never observed with only some of its members bound.
func TestValidateRejectsPartialGangPublication(t *testing.T) {
	w := model.Empty()
	w.Version = 3
	w.Operations["n"] = model.LedgerEntry{Event: model.Event{Version: 1, Operation: "n", Kind: "NodeApplied", Subject: "n"}, Fingerprint: hash(0)}
	w.Operations["pa"] = model.LedgerEntry{Event: model.Event{Version: 2, Operation: "pa", Kind: "PodApplied", Subject: "a"}, Fingerprint: hash(1)}
	w.Operations["pb"] = model.LedgerEntry{Event: model.Event{Version: 3, Operation: "pb", Kind: "PodApplied", Subject: "b"}, Fingerprint: hash(2)}
	w.Nodes["n"] = model.NodeRecord{UID: "n", Name: "n", Zone: "a", Ready: true, ResourceVersion: 1, Allocatable: model.Vector{CPU: 100, Slots: 4}}
	gang := &model.GangRef{Name: "g", Size: 2}
	for i, uid := range []string{"a", "b"} {
		w.Pods[uid] = model.PodSpec{UID: uid, Name: uid, Namespace: "ns", ResourceVersion: uint64(i + 2),
			Requests: model.Vector{CPU: 10, Slots: 1}, Gang: gang}
		w.Queue[uid] = model.QueueEntry{PodUID: uid, PodVersion: uint64(i + 2), SubmitSequence: uint64(i + 2),
			State: model.Admitted, Gang: model.GangOf(w.Pods[uid])}
	}
	if err := Validate(w); err != nil {
		t.Fatalf("baseline world invalid: %v", err)
	}
	// Publish only member "a": this must be rejected as a half group.
	a := w.Queue["a"]
	a.State = model.Bound
	w.Queue["a"] = a
	op := model.LedgerEntry{Event: model.Event{Version: 3, Operation: "pa", Kind: "GangBound", Subject: "a"}, Fingerprint: hash(3)}
	w.Operations["pa"] = op
	w.Bindings["a"] = model.Binding{PodUID: "a", NodeUID: "n", PodVersion: 2, NodeVersion: 1, ResourceVersion: 3, Operation: "pa", Requests: model.Vector{CPU: 10, Slots: 1}}
	if err := Validate(w); err == nil {
		t.Fatal("validation accepted a partially published gang")
	}
}

func hash(n byte) string {
	const digits = "0123456789abcdef"
	out := make([]byte, 64)
	for i := range out {
		out[i] = digits[(int(n)+i)%16]
	}
	return string(out)
}
