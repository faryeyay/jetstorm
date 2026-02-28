package events

import (
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"time"
)

// Severity represents the urgency level of a detected issue.
type Severity string

const (
	SeverityCritical Severity = "Critical"
	SeverityWarning  Severity = "Warning"
	SeverityInfo     Severity = "Info"
)

// JetstormEvent is an analyzed cluster event enriched with context and
// reasoning, ready to be dispatched through an EventBridge.
type JetstormEvent struct {
	ID            string        `json:"id"`
	Timestamp     time.Time     `json:"timestamp"`
	Severity      Severity      `json:"severity"`
	Category      string        `json:"category"`
	Summary       string        `json:"summary"`
	Reason        string        `json:"reason"`
	OriginalEvent EventSnapshot `json:"originalEvent"`
	Context       EventContext  `json:"context"`
}

// EventSnapshot is a portable representation of the original Kubernetes event.
type EventSnapshot struct {
	Name           string          `json:"name"`
	Namespace      string          `json:"namespace"`
	Reason         string          `json:"reason"`
	Message        string          `json:"message"`
	Type           string          `json:"type"`
	Count          int32           `json:"count"`
	InvolvedObject ObjectReference `json:"involvedObject"`
	FirstTimestamp time.Time       `json:"firstTimestamp"`
	LastTimestamp  time.Time       `json:"lastTimestamp"`
}

// ObjectReference identifies the Kubernetes resource an event relates to.
type ObjectReference struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Name       string `json:"name"`
	Namespace  string `json:"namespace"`
}

// EventContext carries additional information to help understand the event.
type EventContext struct {
	Namespace    string            `json:"namespace"`
	ResourceKind string            `json:"resourceKind"`
	ResourceName string            `json:"resourceName"`
	ClusterName  string            `json:"clusterName,omitempty"`
	Labels       map[string]string `json:"labels,omitempty"`
}

// GenerateID produces a deterministic short ID from key event fields.
// Uses FNV-64a for speed — no cryptographic properties are needed here.
func GenerateID(namespace, name, reason string, ts time.Time) string {
	h := fnv.New64a()
	fmt.Fprintf(h, "%s/%s/%s/%d", namespace, name, reason, ts.UnixNano())
	return hex.EncodeToString(h.Sum(nil))
}

// Fingerprint produces a deduplication key for a (scope, object, reason)
// tuple.  The scope is typically the Reasoner's namespaced name so that
// independent Reasoners maintain independent dedup windows.  Unlike
// GenerateID the fingerprint is timestamp-independent — two events about
// the same resource/reason will always produce the same fingerprint.
func Fingerprint(scope, kind, namespace, name, reason string) string {
	h := fnv.New64a()
	fmt.Fprintf(h, "fp/%s/%s/%s/%s/%s", scope, kind, namespace, name, reason)
	return hex.EncodeToString(h.Sum(nil))
}
