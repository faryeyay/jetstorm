package events

import (
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
)

// Analyzer inspects a Kubernetes event and optionally produces a JetstormEvent
// when it detects an actionable issue.
type Analyzer interface {
	Name() string
	Analyze(ev *corev1.Event) *JetstormEvent
}

func snapshotFrom(ev *corev1.Event) EventSnapshot {
	first := ev.FirstTimestamp.Time
	if first.IsZero() {
		first = ev.EventTime.Time
	}
	last := ev.LastTimestamp.Time
	if last.IsZero() {
		last = first
	}
	return EventSnapshot{
		Name:      ev.Name,
		Namespace: ev.Namespace,
		Reason:    ev.Reason,
		Message:   ev.Message,
		Type:      ev.Type,
		Count:     ev.Count,
		InvolvedObject: ObjectReference{
			APIVersion: ev.InvolvedObject.APIVersion,
			Kind:       ev.InvolvedObject.Kind,
			Name:       ev.InvolvedObject.Name,
			Namespace:  ev.InvolvedObject.Namespace,
		},
		FirstTimestamp: first,
		LastTimestamp:  last,
	}
}

// ---------------------------------------------------------------------------
// CrashLoopAnalyzer — detects pods stuck in CrashLoopBackOff
// ---------------------------------------------------------------------------

type CrashLoopAnalyzer struct{}

func (a *CrashLoopAnalyzer) Name() string { return "CrashLoop" }

func (a *CrashLoopAnalyzer) Analyze(ev *corev1.Event) *JetstormEvent {
	if ev.InvolvedObject.Kind != "Pod" {
		return nil
	}
	msg := strings.ToLower(ev.Message)
	if ev.Reason != "BackOff" &&
		!strings.Contains(msg, "crashloopbackoff") &&
		!strings.Contains(msg, "back-off restarting") {
		return nil
	}

	now := time.Now()
	return &JetstormEvent{
		ID:        GenerateID(ev.InvolvedObject.Namespace, ev.InvolvedObject.Name, ev.Reason, now),
		Timestamp: now,
		Severity:  SeverityCritical,
		Category:  "CrashLoopBackOff",
		Summary: fmt.Sprintf("Pod %s/%s is in CrashLoopBackOff",
			ev.InvolvedObject.Namespace, ev.InvolvedObject.Name),
		Reason: fmt.Sprintf(
			"Container is repeatedly crashing and being restarted by the kubelet. "+
				"Common causes include application errors, missing configuration, "+
				"OOM kills, or failed health checks. Original message: %s", ev.Message),
		OriginalEvent: snapshotFrom(ev),
		Context: EventContext{
			Namespace:    ev.InvolvedObject.Namespace,
			ResourceKind: "Pod",
			ResourceName: ev.InvolvedObject.Name,
		},
	}
}

// ---------------------------------------------------------------------------
// SecretFailureAnalyzer — detects secret sync failures (Vault, ESO, etc.)
// ---------------------------------------------------------------------------

type SecretFailureAnalyzer struct{}

func (a *SecretFailureAnalyzer) Name() string { return "SecretFailure" }

func (a *SecretFailureAnalyzer) Analyze(ev *corev1.Event) *JetstormEvent {
	kind := ev.InvolvedObject.Kind
	isSecretRelated := kind == "ExternalSecret" ||
		kind == "ClusterSecretStore" ||
		kind == "SecretStore"
	if !isSecretRelated {
		return nil
	}

	msg := strings.ToLower(ev.Message)
	reason := strings.ToLower(ev.Reason)
	isFailure := strings.Contains(reason, "error") ||
		strings.Contains(reason, "failed") ||
		strings.Contains(msg, "auth") ||
		strings.Contains(msg, "permission") ||
		strings.Contains(msg, "forbidden") ||
		strings.Contains(msg, "unauthorized") ||
		strings.Contains(msg, "could not access")
	if !isFailure {
		return nil
	}

	now := time.Now()
	return &JetstormEvent{
		ID:        GenerateID(ev.InvolvedObject.Namespace, ev.InvolvedObject.Name, ev.Reason, now),
		Timestamp: now,
		Severity:  SeverityCritical,
		Category:  "SecretSyncFailure",
		Summary: fmt.Sprintf("%s %s/%s failed to sync",
			kind, ev.InvolvedObject.Namespace, ev.InvolvedObject.Name),
		Reason: fmt.Sprintf(
			"Secret synchronization failed, likely due to authentication or "+
				"permission issues with the secret backend (e.g. Vault, AWS Secrets "+
				"Manager). Workloads depending on this secret may start with stale or "+
				"missing credentials. Original message: %s", ev.Message),
		OriginalEvent: snapshotFrom(ev),
		Context: EventContext{
			Namespace:    ev.InvolvedObject.Namespace,
			ResourceKind: kind,
			ResourceName: ev.InvolvedObject.Name,
		},
	}
}

// ---------------------------------------------------------------------------
// PVCIssueAnalyzer — detects PVC provisioning and binding failures
// ---------------------------------------------------------------------------

type PVCIssueAnalyzer struct{}

func (a *PVCIssueAnalyzer) Name() string { return "PVCIssue" }

func (a *PVCIssueAnalyzer) Analyze(ev *corev1.Event) *JetstormEvent {
	if ev.InvolvedObject.Kind != "PersistentVolumeClaim" {
		return nil
	}

	reason := strings.ToLower(ev.Reason)
	msg := strings.ToLower(ev.Message)
	isFailure := reason == "provisioningfailed" ||
		reason == "failedbinding" ||
		strings.Contains(msg, "no persistent volumes available") ||
		(strings.Contains(msg, "storageclass") && strings.Contains(msg, "not found")) ||
		strings.Contains(msg, "waiting for a volume to be created") ||
		strings.Contains(msg, "failed to provision volume")
	if !isFailure {
		return nil
	}

	severity := SeverityWarning
	if strings.Contains(reason, "failed") {
		severity = SeverityCritical
	}

	now := time.Now()
	return &JetstormEvent{
		ID:        GenerateID(ev.InvolvedObject.Namespace, ev.InvolvedObject.Name, ev.Reason, now),
		Timestamp: now,
		Severity:  severity,
		Category:  "PVCProvisioningFailure",
		Summary: fmt.Sprintf("PVC %s/%s cannot bind a volume",
			ev.InvolvedObject.Namespace, ev.InvolvedObject.Name),
		Reason: fmt.Sprintf(
			"PersistentVolumeClaim is unable to bind to a volume. This may indicate "+
				"a missing or misconfigured StorageClass, insufficient storage capacity "+
				"in the cluster, or an issue with the CSI driver. Stateful workloads "+
				"depending on this PVC will not start. Original message: %s", ev.Message),
		OriginalEvent: snapshotFrom(ev),
		Context: EventContext{
			Namespace:    ev.InvolvedObject.Namespace,
			ResourceKind: "PersistentVolumeClaim",
			ResourceName: ev.InvolvedObject.Name,
		},
	}
}

// DefaultAnalyzers returns all built-in analyzers.
func DefaultAnalyzers() []Analyzer {
	return []Analyzer{
		&CrashLoopAnalyzer{},
		&SecretFailureAnalyzer{},
		&PVCIssueAnalyzer{},
	}
}
