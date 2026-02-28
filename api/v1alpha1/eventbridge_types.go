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

// EventBridgeSpec defines the desired state of EventBridge.
type EventBridgeSpec struct {
	// Brokers is the list of Kafka brokers to connect to.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=32
	Brokers []string `json:"brokers"`

	// Topic is the Kafka topic to publish events to.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=249
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9._-]+$`
	Topic string `json:"topic"`

	// CheckInterval controls how often the EventBridge re-validates its
	// broker configuration. Defaults to 5m when omitted.
	// +optional
	CheckInterval *metav1.Duration `json:"checkInterval,omitempty"`
}

// EventBridgeStatus defines the observed state of EventBridge.
type EventBridgeStatus struct {
	// conditions represent the latest observations of the EventBridge's state.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Connected indicates whether the EventBridge can reach its configured brokers.
	Connected bool `json:"connected"`

	// LastMessageTimestamp is the time the most recent event was dispatched.
	// +optional
	LastMessageTimestamp *metav1.Time `json:"lastMessageTimestamp,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Topic",type=string,JSONPath=`.spec.topic`
// +kubebuilder:printcolumn:name="Connected",type=boolean,JSONPath=`.status.connected`

// EventBridge is the Schema for the eventbridges API.
type EventBridge struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec EventBridgeSpec `json:"spec"`

	// +optional
	Status EventBridgeStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// EventBridgeList contains a list of EventBridge
type EventBridgeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []EventBridge `json:"items"`
}

func init() {
	SchemeBuilder.Register(&EventBridge{}, &EventBridgeList{})
}
