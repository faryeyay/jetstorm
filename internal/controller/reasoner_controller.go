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
	"encoding/json"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	jetstormv1alpha1 "hadrian.io/jetstorm/api/v1alpha1"
	"hadrian.io/jetstorm/internal/events"
)

// ReasonerReconciler watches Kubernetes events for cluster issues and
// dispatches enriched notifications through EventBridges.
type ReasonerReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	// EventCache deduplicates events so that the same issue for the same
	// resource is not emitted more than once within a configurable window.
	// Nil disables deduplication.
	EventCache *events.EventCache

	// Shard limits this replica to a subset of events when running multiple
	// operator replicas for horizontal scale-out.  Nil disables sharding
	// (all events are processed).
	Shard *ShardFilter
}

// +kubebuilder:rbac:groups=jetstorm.hadrian.io.hadrian.io,resources=reasoners,verbs=get;list;watch
// +kubebuilder:rbac:groups=jetstorm.hadrian.io.hadrian.io,resources=reasoners/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=jetstorm.hadrian.io.hadrian.io,resources=reasoners/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=events,verbs=get;list;watch
// +kubebuilder:rbac:groups=jetstorm.hadrian.io.hadrian.io,resources=eventbridges,verbs=get;list;watch
// +kubebuilder:rbac:groups=jetstorm.hadrian.io.hadrian.io,resources=eventbridges/status,verbs=get

const (
	defaultPollInterval    = 30 * time.Second
	defaultInitialLookback = time.Hour
	defaultCheckInterval   = 5 * time.Minute
)

func (r *ReasonerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var reasoner jetstormv1alpha1.Reasoner
	if err := r.Get(ctx, req.NamespacedName, &reasoner); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	const minPollInterval = 10 * time.Second

	pollInterval := defaultPollInterval
	if reasoner.Spec.PollInterval != nil {
		pollInterval = reasoner.Spec.PollInterval.Duration
	}
	if pollInterval < minPollInterval {
		log.Info("PollInterval below minimum, clamping", "requested", pollInterval, "minimum", minPollInterval)
		pollInterval = minPollInterval
	}

	analyzers := r.buildAnalyzers(&reasoner)
	if len(analyzers) == 0 {
		log.V(1).Info("No analyzers enabled, nothing to do")
		return ctrl.Result{RequeueAfter: pollInterval}, nil
	}

	lookback := defaultInitialLookback
	if reasoner.Spec.InitialLookback != nil {
		lookback = reasoner.Spec.InitialLookback.Duration
	}
	since := time.Now().Add(-lookback)
	if reasoner.Status.LastProcessedTime != nil {
		since = reasoner.Status.LastProcessedTime.Time
	}

	// Resolve the EventBridge once for the entire reconcile cycle rather
	// than once per dispatched event.
	var bridge jetstormv1alpha1.EventBridge
	bridgeKey := types.NamespacedName{Name: reasoner.Spec.EventBridgeRef, Namespace: reasoner.Namespace}
	if err := r.Get(ctx, bridgeKey, &bridge); err != nil {
		if apierrors.IsNotFound(err) {
			log.Info("EventBridge not found, waiting", "eventBridge", reasoner.Spec.EventBridgeRef)
			now := metav1.Now()
			setCondition(&reasoner.Status.Conditions, metav1.Condition{
				Type:               "Ready",
				Status:             metav1.ConditionFalse,
				ObservedGeneration: reasoner.Generation,
				LastTransitionTime: now,
				Reason:             "EventBridgeNotFound",
				Message:            fmt.Sprintf("EventBridge %q not found in namespace %q", reasoner.Spec.EventBridgeRef, reasoner.Namespace),
			})
			_ = r.Status().Update(ctx, &reasoner)
			return ctrl.Result{RequeueAfter: pollInterval}, nil
		}
		return ctrl.Result{}, err
	}

	k8sEvents, err := r.listWarningEvents(ctx, reasoner.Spec.Namespaces)
	if err != nil {
		log.Error(err, "Failed to list cluster events")
		return ctrl.Result{}, err
	}

	reasonerKey := req.String()
	var processed, emitted, deduplicated int64
	for i := range k8sEvents {
		ev := &k8sEvents[i]
		ts := eventTimestamp(ev)
		if ts.Before(since) || ts.Equal(since) {
			continue
		}

		if !r.Shard.Owns(ev.InvolvedObject.Namespace, ev.InvolvedObject.Name) {
			continue
		}

		processed++
		for _, a := range analyzers {
			je := a.Analyze(ev)
			if je == nil {
				continue
			}

			fp := events.Fingerprint(
				reasonerKey,
				ev.InvolvedObject.Kind,
				ev.InvolvedObject.Namespace,
				ev.InvolvedObject.Name,
				ev.Reason,
			)
			if r.EventCache != nil && r.EventCache.SeenOrRecord(fp) {
				deduplicated++
				log.V(1).Info("Duplicate event suppressed",
					"category", je.Category,
					"fingerprint", fp,
				)
				break
			}

			emitted++
			log.Info("Issue detected",
				"category", je.Category,
				"severity", string(je.Severity),
				"summary", je.Summary,
			)

			if err := r.dispatch(ctx, &bridge, je); err != nil {
				log.Error(err, "Failed to dispatch event",
					"category", je.Category,
					"eventBridge", reasoner.Spec.EventBridgeRef,
				)
			}
			break
		}
	}

	if r.EventCache != nil {
		r.EventCache.Sweep()
	}

	now := metav1.Now()
	reasoner.Status.EventsProcessed += processed
	reasoner.Status.EventsEmitted += emitted
	reasoner.Status.EventsDeduplicated += deduplicated
	reasoner.Status.LastProcessedTime = &now

	setCondition(&reasoner.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionTrue,
		ObservedGeneration: reasoner.Generation,
		LastTransitionTime: now,
		Reason:             "Reconciled",
		Message:            fmt.Sprintf("Processed %d events, emitted %d, deduplicated %d", processed, emitted, deduplicated),
	})

	if err := r.Status().Update(ctx, &reasoner); err != nil {
		log.Error(err, "Failed to update Reasoner status")
		return ctrl.Result{}, err
	}

	return ctrl.Result{RequeueAfter: pollInterval}, nil
}

// buildAnalyzers returns the set of enabled analyzers based on the Reasoner spec.
func (r *ReasonerReconciler) buildAnalyzers(reasoner *jetstormv1alpha1.Reasoner) []events.Analyzer {
	cfg := reasoner.Spec.Analyzers
	enabled := func(flag *bool) bool { return flag == nil || *flag }

	var out []events.Analyzer
	if enabled(cfg.CrashLoop) {
		out = append(out, &events.CrashLoopAnalyzer{})
	}
	if enabled(cfg.SecretFailure) {
		out = append(out, &events.SecretFailureAnalyzer{})
	}
	if enabled(cfg.PVCIssue) {
		out = append(out, &events.PVCIssueAnalyzer{})
	}
	return out
}

// listWarningEvents fetches Warning-type K8s events from the specified namespaces.
// An empty slice means all namespaces.
//
// The manager's informer cache is configured (via cache.Options.ByObject) to
// watch only Warning events, so every item returned by List is already a
// Warning — no client-side filtering is needed.
func (r *ReasonerReconciler) listWarningEvents(ctx context.Context, namespaces []string) ([]corev1.Event, error) {
	if len(namespaces) == 0 {
		var list corev1.EventList
		if err := r.List(ctx, &list); err != nil {
			return nil, err
		}
		return list.Items, nil
	}

	var all []corev1.Event
	for _, ns := range namespaces {
		var list corev1.EventList
		if err := r.List(ctx, &list, client.InNamespace(ns)); err != nil {
			return nil, fmt.Errorf("listing events in namespace %s: %w", ns, err)
		}
		all = append(all, list.Items...)
	}
	return all, nil
}

func eventTimestamp(ev *corev1.Event) time.Time {
	if !ev.LastTimestamp.Time.IsZero() {
		return ev.LastTimestamp.Time
	}
	if !ev.EventTime.Time.IsZero() {
		return ev.EventTime.Time
	}
	return ev.FirstTimestamp.Time
}

// dispatch sends the analyzed event through the pre-resolved EventBridge.
// Currently serialises and logs the payload; Kafka publishing will be added later.
func (r *ReasonerReconciler) dispatch(ctx context.Context, bridge *jetstormv1alpha1.EventBridge, je *events.JetstormEvent) error {
	log := logf.FromContext(ctx)

	payload, err := json.Marshal(je)
	if err != nil {
		return fmt.Errorf("marshaling event: %w", err)
	}

	// TODO(kafka): publish payload to bridge.Spec.Topic via bridge.Spec.Brokers
	log.Info("Event dispatched",
		"eventBridge", bridge.Name,
		"topic", bridge.Spec.Topic,
		"brokerCount", len(bridge.Spec.Brokers),
		"category", je.Category,
		"severity", string(je.Severity),
		"payloadBytes", len(payload),
	)

	return nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *ReasonerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&jetstormv1alpha1.Reasoner{}).
		Watches(
			&corev1.Event{},
			handler.EnqueueRequestsFromMapFunc(r.mapEventToReasonerRequests),
		).
		Named("reasoner").
		Complete(r)
}

// mapEventToReasonerRequests enqueues every Reasoner whose namespace filter
// matches the incoming Kubernetes event, provided the event belongs to this
// replica's shard.
func (r *ReasonerReconciler) mapEventToReasonerRequests(ctx context.Context, obj client.Object) []reconcile.Request {
	ev, ok := obj.(*corev1.Event)
	if !ok || ev.Type != corev1.EventTypeWarning {
		return nil
	}

	if !r.Shard.Owns(ev.InvolvedObject.Namespace, ev.InvolvedObject.Name) {
		return nil
	}

	var list jetstormv1alpha1.ReasonerList
	if err := r.List(ctx, &list); err != nil {
		return nil
	}

	var reqs []reconcile.Request
	for _, reasoner := range list.Items {
		if namespaceMatches(reasoner.Spec.Namespaces, ev.InvolvedObject.Namespace) {
			reqs = append(reqs, reconcile.Request{
				NamespacedName: types.NamespacedName{
					Name:      reasoner.Name,
					Namespace: reasoner.Namespace,
				},
			})
		}
	}
	return reqs
}

func namespaceMatches(filter []string, ns string) bool {
	if len(filter) == 0 {
		return true
	}
	for _, n := range filter {
		if n == ns {
			return true
		}
	}
	return false
}
