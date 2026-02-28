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

package controller

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	jetstormv1alpha1 "hadrian.io/jetstorm/api/v1alpha1"
)

// EventBridgeReconciler reconciles EventBridge objects, validating their
// configuration and reporting readiness status.
type EventBridgeReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=jetstorm.hadrian.io.hadrian.io,resources=eventbridges,verbs=get;list;watch
// +kubebuilder:rbac:groups=jetstorm.hadrian.io.hadrian.io,resources=eventbridges/status,verbs=get;update;patch

func (r *EventBridgeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var bridge jetstormv1alpha1.EventBridge
	if err := r.Get(ctx, req.NamespacedName, &bridge); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	checkInterval := defaultCheckInterval
	if bridge.Spec.CheckInterval != nil {
		checkInterval = bridge.Spec.CheckInterval.Duration
	}

	now := metav1.Now()
	var ready bool
	var reason, message string

	switch {
	case len(bridge.Spec.Brokers) == 0:
		reason, message = "NoBrokers", "At least one Kafka broker must be configured"
	case bridge.Spec.Topic == "":
		reason, message = "NoTopic", "A Kafka topic must be configured"
	default:
		ready = true
		// TODO(kafka): perform actual broker connectivity check
		reason = "Configured"
		message = fmt.Sprintf("EventBridge configured with %d broker(s), topic %q",
			len(bridge.Spec.Brokers), bridge.Spec.Topic)
	}

	bridge.Status.Connected = ready
	condStatus := metav1.ConditionFalse
	if ready {
		condStatus = metav1.ConditionTrue
	}
	setCondition(&bridge.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             condStatus,
		ObservedGeneration: bridge.Generation,
		LastTransitionTime: now,
		Reason:             reason,
		Message:            message,
	})

	if err := r.Status().Update(ctx, &bridge); err != nil {
		log.Error(err, "Failed to update EventBridge status")
		return ctrl.Result{}, err
	}

	if !ready {
		return ctrl.Result{}, nil
	}

	log.Info("EventBridge reconciled",
		"brokerCount", len(bridge.Spec.Brokers),
		"topic", bridge.Spec.Topic,
		"connected", bridge.Status.Connected,
	)

	return ctrl.Result{RequeueAfter: checkInterval}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *EventBridgeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&jetstormv1alpha1.EventBridge{}).
		Named("eventbridge").
		Complete(r)
}
