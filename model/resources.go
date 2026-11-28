package model

import (
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"time"
)

const Version = "podweave.io/v1"
const MaxQuantity int64 = 1 << 50

var (
	ErrInvalid     = errors.New("invalid resource")
	ErrConflict    = errors.New("version or identity conflict")
	ErrNotFound    = errors.New("resource not found")
	ErrExpired     = errors.New("cursor or attempt expired")
	ErrUnavailable = errors.New("state unavailable")
	ErrNoChange    = errors.New("no state change")
	labelPattern   = regexp.MustCompile("^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$")
	tokenPattern   = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
)

func Invalid(reason string) error  { return fmt.Errorf("%w: %s", ErrInvalid, reason) }
func Conflict(reason string) error { return fmt.Errorf("%w: %s", ErrConflict, reason) }
func Label(value string) bool      { return labelPattern.MatchString(value) }
func Token(value string) bool      { return tokenPattern.MatchString(value) }

type Vector struct {
	CPU    int64 `json:"cpuMillis"`
	Memory int64 `json:"memoryBytes"`
	Slots  int64 `json:"slots"`
}

func (v Vector) Validate() error {
	if v.CPU < 0 || v.CPU > MaxQuantity || v.Memory < 0 || v.Memory > MaxQuantity || v.Slots < 0 || v.Slots > MaxQuantity {
		return Invalid("resource quantities must be nonnegative and within bounds")
	}
	return nil
}

func (v Vector) Fits(needed Vector) bool {
	return v.CPU >= needed.CPU && v.Memory >= needed.Memory && v.Slots >= needed.Slots
}

func (v Vector) Add(other Vector) Vector {
	return Vector{v.CPU + other.CPU, v.Memory + other.Memory, v.Slots + other.Slots}
}

func (v Vector) Sub(other Vector) Vector {
	return Vector{v.CPU - other.CPU, v.Memory - other.Memory, v.Slots - other.Slots}
}

func (v Vector) Clamp() Vector {
	return Vector{max(0, v.CPU), max(0, v.Memory), max(0, v.Slots)}
}

func (v Vector) Min(other Vector) Vector {
	return Vector{min(v.CPU, other.CPU), min(v.Memory, other.Memory), min(v.Slots, other.Slots)}
}

func CompareVector(a, b Vector) int {
	if a.CPU != b.CPU {
		if a.CPU < b.CPU {
			return -1
		}
		return 1
	}
	if a.Memory != b.Memory {
		if a.Memory < b.Memory {
			return -1
		}
		return 1
	}
	if a.Slots < b.Slots {
		return -1
	}
	if a.Slots > b.Slots {
		return 1
	}
	return 0
}

type Selector map[string]string

func (s Selector) Matches(labels Selector) bool {
	for k, v := range s {
		if labels[k] != v {
			return false
		}
	}
	return true
}

func (s Selector) Validate() error {
	if len(s) > 32 {
		return Invalid("too many labels")
	}
	for k, v := range s {
		if !Token(k) || !Token(v) {
			return Invalid("invalid label key or value")
		}
	}
	return nil
}

type NodeRecord struct {
	UID             string    `json:"uid"`
	Name            string    `json:"name"`
	Zone            string    `json:"zone"`
	ResourceVersion uint64    `json:"resourceVersion"`
	CordonVersion   uint64    `json:"cordonVersion,omitempty"`
	Ready           bool      `json:"ready"`
	Retired         bool      `json:"retired,omitempty"`
	Labels          Selector  `json:"labels,omitempty"`
	Taints          []string  `json:"taints,omitempty"`
	Allocatable     Vector    `json:"allocatable"`
	HealthLeaseMS   int64     `json:"healthLeaseMillis,omitempty"`
	LastHealthAt    time.Time `json:"lastHealthAt,omitempty"`
}

// HealthLeaseEnabled reports whether the node UID was registered with a health lease.
// Nodes without a lease keep the legacy Ready-only behaviour.
func (n NodeRecord) HealthLeaseEnabled() bool { return n.HealthLeaseMS > 0 }

// HealthLeaseExpired reports a leased node whose most recent agent health report
// has aged past its lease. A lease with no report yet is treated as expired.
func (n NodeRecord) HealthLeaseExpired(now time.Time) bool {
	if n.HealthLeaseMS <= 0 || n.LastHealthAt.IsZero() {
		return n.HealthLeaseMS > 0
	}
	return !now.Before(n.LastHealthAt.Add(time.Duration(n.HealthLeaseMS) * time.Millisecond))
}

// HealthyAt merges the legacy Ready gate with the health lease. Leased nodes
// that have lost their lease stop contributing readiness while retaining residents.
func (n NodeRecord) HealthyAt(now time.Time) bool {
	return n.Ready && !n.Retired && !n.HealthLeaseExpired(now)
}

// EligibleAt is the time-aware scheduling gate. A leased node whose lease has
// expired is treated like an unready or cordoned node and accepts no new binding.
func (n NodeRecord) EligibleAt(p PodSpec, now time.Time) bool {
	if !n.Ready || n.Retired || n.CordonVersion != 0 || n.HealthLeaseExpired(now) ||
		!p.NodeSelector.Matches(n.Labels) {
		return false
	}
	for _, t := range n.Taints {
		if !slices.Contains(p.Tolerates, t) {
			return false
		}
	}
	return true
}

func (n NodeRecord) Validate() error {
	if !Token(n.UID) || !Label(n.Name) || !Label(n.Zone) || n.CordonVersion > n.ResourceVersion ||
		n.Retired && (n.Ready || n.CordonVersion == 0) {
		return Invalid("node identity, zone or lifecycle")
	}
	if n.HealthLeaseMS < 0 || n.HealthLeaseMS > 3600000 {
		return Invalid("node health lease must be within one hour")
	}
	if err := n.Labels.Validate(); err != nil {
		return err
	}
	if err := validateTerms(n.Taints); err != nil {
		return err
	}
	return n.Allocatable.Validate()
}

func (n NodeRecord) Eligible(p PodSpec) bool {
	return n.EligibleAt(p, time.Now().UTC())
}

func (n NodeRecord) Clone() NodeRecord {
	n.Labels = maps.Clone(n.Labels)
	n.Taints = slices.Clone(n.Taints)
	return n
}

type SpreadRule struct {
	Selector Selector `json:"selector"`
	MaxSkew  int      `json:"maxSkew"`
}

type PodSpec struct {
	UID             string      `json:"uid"`
	Namespace       string      `json:"namespace"`
	Name            string      `json:"name"`
	ResourceVersion uint64      `json:"resourceVersion"`
	Priority        int         `json:"priority"`
	Requests        Vector      `json:"requests"`
	Labels          Selector    `json:"labels,omitempty"`
	NodeSelector    Selector    `json:"nodeSelector,omitempty"`
	Tolerates       []string    `json:"tolerates,omitempty"`
	Spread          *SpreadRule `json:"spread,omitempty"`
	Terminated      bool        `json:"terminated,omitempty"`
}

func (p PodSpec) Validate() error {
	if !Token(p.UID) || !Label(p.Namespace) || !Label(p.Name) || p.Priority < -1000000 || p.Priority > 1000000 {
		return Invalid("pod identity or priority")
	}
	if err := p.Requests.Validate(); err != nil {
		return err
	}
	if p.Requests.Slots != 1 {
		return Invalid("a pod requests exactly one slot")
	}
	for _, s := range []Selector{p.Labels, p.NodeSelector} {
		if err := s.Validate(); err != nil {
			return err
		}
	}
	if err := validateTerms(p.Tolerates); err != nil {
		return err
	}
	if p.Spread != nil {
		if len(p.Spread.Selector) == 0 || p.Spread.MaxSkew < 1 || p.Spread.MaxSkew > 10000 {
			return Invalid("spread selector or skew")
		}
		return p.Spread.Selector.Validate()
	}
	return nil
}

func (p PodSpec) Clone() PodSpec {
	p.Labels = maps.Clone(p.Labels)
	p.NodeSelector = maps.Clone(p.NodeSelector)
	p.Tolerates = slices.Clone(p.Tolerates)
	if p.Spread != nil {
		rule := *p.Spread
		rule.Selector = maps.Clone(rule.Selector)
		p.Spread = &rule
	}
	return p
}

type PDB struct {
	UID             string   `json:"uid"`
	Namespace       string   `json:"namespace"`
	Name            string   `json:"name"`
	ResourceVersion uint64   `json:"resourceVersion"`
	Selector        Selector `json:"selector"`
	MinAvailable    int      `json:"minAvailable"`
}

func (p PDB) Validate() error {
	if !Token(p.UID) || !Label(p.Namespace) || !Label(p.Name) || len(p.Selector) == 0 ||
		p.MinAvailable < 0 || p.MinAvailable > 100000 {
		return Invalid("budget identity, selector or minAvailable")
	}
	return p.Selector.Validate()
}

func (p PDB) Matches(pod PodSpec) bool {
	return p.Namespace == pod.Namespace && p.Selector.Matches(pod.Labels)
}

func validateTerms(values []string) error {
	if len(values) > 32 {
		return Invalid("too many taints or tolerations")
	}
	for i, value := range values {
		if !Token(value) || slices.Contains(values[:i], value) {
			return Invalid("invalid or duplicate taint or toleration")
		}
	}
	return nil
}
