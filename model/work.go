package model

import "time"

const (
	Admitted  = "ADMITTED"
	Claimed   = "CLAIMED"
	Parked    = "PARKED"
	Nominated = "NOMINATED"
	Bound     = "BOUND"
	Finished  = "FINISHED"

	EvictionAccepted   = "Accepted"
	EvictionTerminated = "ObservedTerminated"
	EvictionCancelled  = "Cancelled"

	NominationActive    = "Active"
	NominationBound     = "Bound"
	NominationCancelled = "Cancelled"

	DrainEvicting  = "Evicting"
	DrainBlocked   = "Blocked"
	DrainWaiting   = "WaitingTermination"
	DrainCompleted = "Completed"
	DrainAborted   = "Aborted"
)

type QueueEntry struct {
	PodUID         string    `json:"podUid"`
	PodVersion     uint64    `json:"podVersion"`
	ClaimVersion   uint64    `json:"claimVersion,omitempty"`
	SubmitSequence uint64    `json:"submitSequence"`
	Attempt        uint64    `json:"attempt"`
	State          string    `json:"state"`
	ClaimOwner     string    `json:"claimOwner,omitempty"`
	ExpiresAt      time.Time `json:"expiresAt,omitempty"`
	NotBefore      time.Time `json:"notBefore,omitempty"`
	Reason         string    `json:"reason,omitempty"`
	Failures       int       `json:"failures"`
}

type Claim struct {
	PodUID     string `json:"podUid"`
	PodVersion uint64 `json:"podVersion"`
	Attempt    uint64 `json:"attempt"`
	Owner      string `json:"owner"`
}

func (q QueueEntry) Claim() Claim {
	return Claim{PodUID: q.PodUID, PodVersion: q.PodVersion, Attempt: q.Attempt, Owner: q.ClaimOwner}
}

func (q *QueueEntry) LeaveClaim(state, reason string) {
	q.State, q.Reason = state, reason
	q.ClaimOwner = ""
	q.ClaimVersion = 0
	q.ExpiresAt = time.Time{}
	q.NotBefore = time.Time{}
}

type Binding struct {
	PodUID          string `json:"podUid"`
	NodeUID         string `json:"nodeUid"`
	PodVersion      uint64 `json:"podVersion"`
	NodeVersion     uint64 `json:"nodeVersion"`
	ResourceVersion uint64 `json:"resourceVersion"`
	Operation       string `json:"operation"`
	Requests        Vector `json:"requests"`
	Ready           bool   `json:"ready"`
	ReadyVersion    uint64 `json:"readyVersion,omitempty"`
}

type BudgetCheck struct {
	UID          string `json:"uid"`
	Version      uint64 `json:"resourceVersion"`
	MinAvailable int    `json:"minAvailable"`
	Ready        int    `json:"ready"`
	Held         int    `json:"held"`
	New          int    `json:"new"`
}

func (b BudgetCheck) Allows() bool {
	return b.New == 0 || b.Ready-b.Held-b.New >= b.MinAvailable
}

type Nomination struct {
	ID              string   `json:"id"`
	PodUID          string   `json:"podUid"`
	PodVersion      uint64   `json:"podVersion"`
	NodeUID         string   `json:"nodeUid"`
	NodeVersion     uint64   `json:"nodeVersion"`
	Attempt         uint64   `json:"attempt"`
	ResourceVersion uint64   `json:"resourceVersion"`
	Requests        Vector   `json:"requests"`
	Held            Vector   `json:"held"`
	Victims         []string `json:"victims"`
	Receipts        []string `json:"receipts"`
	State           string   `json:"state"`
	Reason          string   `json:"reason,omitempty"`
}

type EvictionReceipt struct {
	ID                string        `json:"id"`
	Operation         string        `json:"operation"`
	PodUID            string        `json:"podUid"`
	NodeUID           string        `json:"nodeUid"`
	BindingVersion    uint64        `json:"bindingVersion"`
	NominationID      string        `json:"nominationId,omitempty"`
	DrainNode         string        `json:"drainNode,omitempty"`
	AcceptedVersion   uint64        `json:"acceptedVersion"`
	DispatchedVersion uint64        `json:"dispatchedVersion,omitempty"`
	FinishedVersion   uint64        `json:"finishedVersion,omitempty"`
	State             string        `json:"state"`
	Budgets           []BudgetCheck `json:"budgets"`
}

type Drain struct {
	NodeUID         string   `json:"nodeUid"`
	Generation      uint64   `json:"generation"`
	Operation       string   `json:"operation"`
	ResourceVersion uint64   `json:"resourceVersion"`
	CordonVersion   uint64   `json:"cordonVersion"`
	Phase           string   `json:"phase"`
	BlockedBy       []string `json:"blockedBy,omitempty"`
	Evictions       []string `json:"evictions"`
	AbortOperation  string   `json:"abortOperation,omitempty"`
	AbortVersion    uint64   `json:"abortVersion,omitempty"`
}

type DrainHistoryEntry struct {
	NodeUID        string   `json:"nodeUid"`
	Generation     uint64   `json:"generation"`
	Phase          string   `json:"phase"`
	StartOperation string   `json:"startOperation"`
	CordonVersion  uint64   `json:"cordonVersion"`
	AbortOperation string   `json:"abortOperation,omitempty"`
	AbortVersion   uint64   `json:"abortVersion,omitempty"`
	Evictions      []string `json:"evictions"`
}

type AgentEvent struct {
	PodUID               string `json:"podUid"`
	NodeUID              string `json:"nodeUid"`
	BindingVersion       uint64 `json:"bindingVersion"`
	EvictionID           string `json:"evictionId,omitempty"`
	ExpectedReadyVersion uint64 `json:"expectedReadyVersion,omitempty"`
	Ready                bool   `json:"ready,omitempty"`
	Terminated           bool   `json:"terminated,omitempty"`
}

type Event struct {
	Version   uint64 `json:"resourceVersion"`
	Operation string `json:"operation"`
	Kind      string `json:"kind"`
	Subject   string `json:"subject"`
	Reason    string `json:"reason,omitempty"`
}
