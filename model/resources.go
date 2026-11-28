package model

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
)

const Version = "podweave.io/v1"
const MaxQuantity int64 = 1 << 50

// Legacy resource dimensions carried by every v1 ledger. They remain first
// class so frozen v1 checkpoints and WAL frames read back byte-for-byte.
const (
	ResourceCPU    = "cpuMillis"
	ResourceMemory = "memoryBytes"
	ResourceSlots  = "slots"
)

// LegacyResources is the dimension set used when a configuration omits one.
func LegacyResources() []string {
	return []string{ResourceCPU, ResourceMemory, ResourceSlots}
}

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

// Resources is a configurable set of discrete, independently accounted
// resource dimensions. A missing dimension reads as zero and can never be
// covered by a surplus of another dimension.
type Resources map[string]int64

// Res builds a resource vector from alternating dimension names and int64
// quantities, e.g. model.Res("cpuMillis", 100, "gpu", 2). It always allocates
// the underlying map, so empty vectors marshal as {} rather than null.
func Res(pairs ...any) Resources {
	if len(pairs)%2 != 0 {
		panic("model.Res requires name/value pairs")
	}
	out := Resources{}
	for i := 0; i < len(pairs); i += 2 {
		name, ok := pairs[i].(string)
		if !ok {
			panic("model.Res dimension names must be strings")
		}
		var value int64
		switch v := pairs[i+1].(type) {
		case int:
			value = int64(v)
		case int64:
			value = v
		default:
			panic("model.Res quantities must be int64")
		}
		out[name] = value
	}
	return out
}

func (r Resources) Get(name string) int64 { return r[name] }

func (r Resources) Clone() Resources {
	if r == nil {
		return Resources{}
	}
	return maps.Clone(r)
}

// Equal compares dimension by dimension; absent and zero entries are equal.
func (r Resources) Equal(other Resources) bool {
	for name, value := range r {
		if value != 0 && other[name] != value {
			return false
		}
	}
	for name, value := range other {
		if value != 0 && r[name] != value {
			return false
		}
	}
	return true
}

func (r Resources) IsZero() bool {
	for _, value := range r {
		if value != 0 {
			return false
		}
	}
	return true
}

// Zeroed returns a vector carrying the same dimensions, each at quantity zero.
// Consumed or cancelled reservations use it so terminal records keep the
// explicit dimension shape instead of collapsing to an empty object.
func (r Resources) Zeroed() Resources {
	out := make(Resources, len(r))
	for name := range r {
		out[name] = 0
	}
	return out
}

func (r Resources) Validate() error {
	for name, value := range r {
		if !Token(name) || value < 0 || value > MaxQuantity {
			return Invalid("resource quantities must use named nonnegative dimensions within bounds")
		}
	}
	return nil
}

// Within rejects dimensions that the deployment configuration does not account.
func (r Resources) Within(dimensions []string) error {
	known := make(map[string]bool, len(dimensions))
	for _, name := range dimensions {
		known[name] = true
	}
	for name, value := range r {
		if value == 0 {
			continue
		}
		if !known[name] {
			return Invalid(fmt.Sprintf("unknown resource dimension %q", name))
		}
	}
	return nil
}

// Fits reports whether every needed dimension is covered on its own. A GPU
// shortage cannot be offset by spare CPU.
func (r Resources) Fits(needed Resources) bool {
	for name, value := range needed {
		if r[name] < value {
			return false
		}
	}
	return true
}

func (r Resources) Add(other Resources) Resources {
	out := r.Clone()
	for name, value := range other {
		out[name] += value
	}
	return out
}

func (r Resources) Sub(other Resources) Resources {
	out := r.Clone()
	for name, value := range other {
		out[name] -= value
	}
	return out
}

func (r Resources) Clamp() Resources {
	out := Resources{}
	for name, value := range r {
		out[name] = max(0, value)
	}
	return out
}

func (r Resources) Min(other Resources) Resources {
	out := Resources{}
	for name, value := range r {
		limit, found := other[name]
		if !found {
			limit = 0
		}
		out[name] = min(value, limit)
	}
	for name, value := range other {
		if _, found := r[name]; !found {
			out[name] = min(0, value)
		}
	}
	return out
}

// Keys returns the sorted union of every dimension present on either vector,
// so ranking and diffs are stable regardless of insertion order.
func (r Resources) keysWith(other Resources) []string {
	seen := make(map[string]bool, len(r)+len(other))
	for name := range r {
		seen[name] = true
	}
	for name := range other {
		seen[name] = true
	}
	out := slices.AppendSeq(make([]string, 0, len(seen)), maps.Keys(seen))
	slices.Sort(out)
	return out
}

// CompareResources orders vectors lexicographically over the sorted union of
// their dimensions, treating absent entries as zero.
func CompareResources(a, b Resources) int {
	for _, name := range a.keysWith(b) {
		if a[name] < b[name] {
			return -1
		}
		if a[name] > b[name] {
			return 1
		}
	}
	return 0
}

// MarshalJSON guarantees an object (never null) and emits dimensions in a
// deterministic order. The legacy dimensions keep their v1 key names.
func (r Resources) MarshalJSON() ([]byte, error) {
	keys := make([]string, 0, len(r))
	for name := range r {
		keys = append(keys, name)
	}
	slices.Sort(keys)
	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, name := range keys {
		if i > 0 {
			buf.WriteByte(',')
		}
		label, err := json.Marshal(name)
		if err != nil {
			return nil, err
		}
		buf.Write(label)
		buf.WriteByte(':')
		value, err := json.Marshal(r[name])
		if err != nil {
			return nil, err
		}
		buf.Write(value)
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

// UnmarshalJSON always yields an allocated map so a decoded object behaves the
// same as one built in memory (nil and empty stay interchangeable via Equal).
func (r *Resources) UnmarshalJSON(data []byte) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		*r = Resources{}
		return nil
	}
	decoded := map[string]int64{}
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*r = Resources(decoded)
	return nil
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
	Allocatable     Resources `json:"allocatable"`
}

func (n NodeRecord) Validate() error {
	if !Token(n.UID) || !Label(n.Name) || !Label(n.Zone) || n.CordonVersion > n.ResourceVersion ||
		n.Retired && (n.Ready || n.CordonVersion == 0) {
		return Invalid("node identity, zone or lifecycle")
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
	if !n.Ready || n.Retired || n.CordonVersion != 0 || !p.NodeSelector.Matches(n.Labels) {
		return false
	}
	for _, t := range n.Taints {
		if !slices.Contains(p.Tolerates, t) {
			return false
		}
	}
	return true
}

func (n NodeRecord) Clone() NodeRecord {
	n.Labels = maps.Clone(n.Labels)
	n.Taints = slices.Clone(n.Taints)
	n.Allocatable = n.Allocatable.Clone()
	return n
}

// SameAs reports whether two node generations carry the same scheduling
// content, comparing maps semantically so decoded and cloned records match.
func (n NodeRecord) SameAs(other NodeRecord) bool {
	return n.UID == other.UID && n.Name == other.Name && n.Zone == other.Zone &&
		n.CordonVersion == other.CordonVersion && n.Ready == other.Ready && n.Retired == other.Retired &&
		maps.Equal(n.Labels, other.Labels) && slices.Equal(n.Taints, other.Taints) &&
		n.Allocatable.Equal(other.Allocatable)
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
	Requests        Resources   `json:"requests"`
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
	// The legacy slot dimension, when the deployment still accounts for it,
	// represents the single placement a pod occupies.
	if slots, found := p.Requests[ResourceSlots]; found && slots != 1 {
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
	p.Requests = p.Requests.Clone()
	if p.Spread != nil {
		rule := *p.Spread
		rule.Selector = maps.Clone(rule.Selector)
		p.Spread = &rule
	}
	return p
}

// SameAs reports whether two pod generations carry the same scheduling
// content, comparing maps and slices semantically.
func (p PodSpec) SameAs(other PodSpec) bool {
	spreadEqual := (p.Spread == nil) == (other.Spread == nil)
	if spreadEqual && p.Spread != nil {
		spreadEqual = p.Spread.MaxSkew == other.Spread.MaxSkew && maps.Equal(p.Spread.Selector, other.Spread.Selector)
	}
	return p.UID == other.UID && p.Namespace == other.Namespace && p.Name == other.Name &&
		p.Priority == other.Priority && p.Requests.Equal(other.Requests) &&
		maps.Equal(p.Labels, other.Labels) && maps.Equal(p.NodeSelector, other.NodeSelector) &&
		slices.Equal(p.Tolerates, other.Tolerates) && spreadEqual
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

// SameAs reports whether two budget generations carry the same content.
func (p PDB) SameAs(other PDB) bool {
	return p.UID == other.UID && p.Namespace == other.Namespace && p.Name == other.Name &&
		p.MinAvailable == other.MinAvailable && maps.Equal(p.Selector, other.Selector)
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
