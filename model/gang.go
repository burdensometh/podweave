package model

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"slices"
)

// GangKey names one joint-placement group. It is a token so it can carry an
// event subject and an operation identity through the durable ledger.
func GangKey(namespace, name string) string {
	sum := sha256.Sum256([]byte(namespace + "\x00" + name))
	return "gang-" + hex.EncodeToString(sum[:16])
}

// GangClaim is the queue's atomic hold over every member of one group. All
// members share one transaction version and one lease.
type GangClaim struct {
	Key       string  `json:"key"`
	Namespace string  `json:"namespace"`
	Name      string  `json:"name"`
	Size      int     `json:"size"`
	Pods      []Claim `json:"pods"`
}

// GangGroup is the live membership of one group. Pods is sorted by UID.
type GangGroup struct {
	Key       string   `json:"key"`
	Namespace string   `json:"namespace"`
	Name      string   `json:"name"`
	Size      int      `json:"size"`
	Pods      []string `json:"pods"`
	Priority  int      `json:"priority"`
}

func gangGroup(w World, key string) (GangGroup, bool) {
	group := GangGroup{Key: key}
	for uid, pod := range w.Pods {
		if pod.Gang == nil || pod.Terminated || GangKey(pod.Namespace, pod.Gang.Name) != key {
			continue
		}
		group.Pods = append(group.Pods, uid)
		group.Priority = max(group.Priority, pod.Priority)
	}
	if len(group.Pods) == 0 {
		return GangGroup{}, false
	}
	slices.Sort(group.Pods)
	lead := w.Pods[group.Pods[0]]
	group.Namespace, group.Name, group.Size = lead.Namespace, lead.Gang.Name, lead.Gang.Size
	return group, true
}

// LiveGang collects the non-terminated pods that currently declare one gang.
func LiveGang(w World, key string) (GangGroup, bool) { return gangGroup(w, key) }

// Gangs lists every live group, ordered by priority then key.
func (w World) Gangs() []GangGroup {
	keys := map[string]bool{}
	for _, pod := range w.Pods {
		if pod.Gang != nil && !pod.Terminated {
			keys[GangKey(pod.Namespace, pod.Gang.Name)] = true
		}
	}
	out := make([]GangGroup, 0, len(keys))
	for key := range keys {
		if group, found := gangGroup(w, key); found {
			out = append(out, group)
		}
	}
	slices.SortFunc(out, func(a, b GangGroup) int {
		if order := cmp.Compare(b.Priority, a.Priority); order != 0 {
			return order
		}
		return cmp.Compare(a.Key, b.Key)
	})
	return out
}

// GangMembers returns the specs of a group's live members in UID order.
func (w World) GangMembers(group GangGroup) []PodSpec {
	pods := make([]PodSpec, 0, len(group.Pods))
	for _, uid := range group.Pods {
		pods = append(pods, w.Pods[uid])
	}
	return pods
}

// GangOf reports the gang key declared by a pod, or the empty string.
func GangOf(p PodSpec) string {
	if p.Gang == nil {
		return ""
	}
	return GangKey(p.Namespace, p.Gang.Name)
}
