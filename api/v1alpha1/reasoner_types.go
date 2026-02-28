/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ReasonerSpec configures which cluster events to monitor and where to
// dispatch enriched notifications.
type ReasonerSpec struct {
	// Namespaces to monitor. If empty, all namespaces are monitored.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	Namespaces []string `json:"namespaces,omitempty"`

	// EventBridgeRef is the name of the EventBridge CR (in the same namespace)
	// that detected events are dispatched through.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	EventBridgeRef string `json:"eventBridgeRef"`

	// Analyzers controls which issue detectors are active.
	// All analyzers are enabled by default when omitted.
	// +optional
	Analyzers AnalyzerConfig `json:"analyzers,omitempty"`

	// PollInterval is how often the Reasoner re-scans for new cluster events.
	// Defaults to 30s when omitted. Must be at least 10s.
	// +optional
	PollInterval *metav1.Duration `json:"pollInterval,omitempty"`

	// InitialLookback is how far back to scan on the first reconciliation
	// when no LastProcessedTime has been recorded. Defaults to 1h.
	// +optional
	InitialLookback *metav1.Duration `json:"initialLookback,omitempty"`
}

// AnalyzerConfig toggles individual event analyzers.
type AnalyzerConfig struct {
	// CrashLoop enables detection of Pods stuck in CrashLoopBackOff.
	// Enabled by default.
	// +optional
	CrashLoop *bool `json:"crashLoop,omitempty"`

	// SecretFailure enables detection of secret synchronization failures
	// (e.g., Vault authentication errors via External Secrets Operator).
	// Enabled by default.
	// +optional
	SecretFailure *bool `json:"secretFailure,omitempty"`

	// PVCIssue enables detection of PersistentVolumeClaim provisioning
	// and binding failures.
	// Enabled by default.
	// +optional
	PVCIssue *bool `json:"pvcIssue,omitempty"`
}

// ReasonerStatus reflects the observed state of the Reasoner.
type ReasonerStatus struct {
	// conditions represent the latest observations of the Reasoner's state.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// EventsProcessed is the running total of Kubernetes events inspected.
	EventsProcessed int64 `json:"eventsProcessed"`

	// EventsEmitted is the running total of events dispatched to the EventBridge.
	EventsEmitted int64 `json:"eventsEmitted"`

	// EventsDeduplicated is the running total of events suppressed by the
	// deduplication cache because the same issue was already emitted recently.
	EventsDeduplicated int64 `json:"eventsDeduplicated"`

	// LastProcessedTime is the timestamp of the most recent event processing run.
	// +optional
	LastProcessedTime *metav1.Time `json:"lastProcessedTime,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Bridge",type=string,JSONPath=`.spec.eventBridgeRef`
// +kubebuilder:printcolumn:name="Processed",type=integer,JSONPath=`.status.eventsProcessed`
// +kubebuilder:printcolumn:name="Emitted",type=integer,JSONPath=`.status.eventsEmitted`
// +kubebuilder:printcolumn:name="Deduped",type=integer,JSONPath=`.status.eventsDeduplicated`

// Reasoner watches Kubernetes events for actionable issues and dispatches
// enriched notifications through an EventBridge.
type Reasoner struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec ReasonerSpec `json:"spec"`

	// +optional
	Status ReasonerStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ReasonerList contains a list of Reasoner
type ReasonerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Reasoner `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Reasoner{}, &ReasonerList{})
}
