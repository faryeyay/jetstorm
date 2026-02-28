# Architecture

This document describes the design of the Jetstorm operator — why it exists, how it processes events, and how its components fit together.

## Goal

Kubernetes clusters continuously emit events that signal problems: pods crash-looping, secrets failing to sync, persistent volumes that won't provision. These signals are transient and easy to miss. Jetstorm exists to catch them, diagnose what went wrong, and hand a structured report to a downstream service that can resolve the issue automatically.

Jetstorm is the **detection and diagnosis** half of an automated remediation pipeline. It deliberately stops short of taking corrective action itself. Instead it produces enriched event payloads and publishes them to Kafka, where a separate resolution service consumes them and decides what to do.

```
┌──────────────┐      ┌───────────┐      ┌───────────────┐      ┌────────────────────┐
│  Kubernetes  │─────▶│ Jetstorm  │─────▶│  Kafka Topic  │─────▶│ Resolution Service │
│   Events     │      │ (diagnose)│      │ (EventBridge) │      │   (take action)    │
└──────────────┘      └───────────┘      └───────────────┘      └────────────────────┘
```

## Custom Resources

Jetstorm introduces two CRDs in the `jetstorm.hadrian.io/v1alpha1` API group.

### Reasoner

A Reasoner defines **what** to watch and **how** to analyze it.

| Field | Purpose |
|---|---|
| `spec.namespaces` | Namespaces to monitor. Empty means cluster-wide. |
| `spec.eventBridgeRef` | Name of the EventBridge CR (same namespace) used for dispatch. |
| `spec.analyzers` | Toggle individual analyzers on or off (`crashLoop`, `secretFailure`, `pvcIssue`). All enabled by default. |
| `spec.pollInterval` | How often to re-scan for events (default 30 s, minimum 10 s). |
| `spec.initialLookback` | On first run, how far back to look for events (default 1 h). |

Status fields track `eventsProcessed`, `eventsEmitted`, `eventsDeduplicated`, and `lastProcessedTime`.

### EventBridge

An EventBridge defines **where** diagnosed events are sent.

| Field | Purpose |
|---|---|
| `spec.brokers` | Kafka bootstrap brokers (1–32). |
| `spec.topic` | Kafka topic name. |
| `spec.checkInterval` | How often to re-validate broker connectivity (default 5 m). |

Status fields track `connected` and `lastMessageTimestamp`.

Multiple Reasoners can reference the same EventBridge, allowing different monitoring scopes to share a single Kafka destination.

## Event Processing Pipeline

The core loop runs inside the Reasoner controller's reconciliation cycle.

```
  ┌─────────────────────────────────────────────────────────────┐
  │                   Reasoner Reconcile Loop                   │
  │                                                             │
  │  1. Fetch Reasoner CR                                       │
  │  2. Resolve EventBridge reference                           │
  │  3. Build analyzer set from spec                            │
  │  4. Determine lookback window                               │
  │       • first run → initialLookback (default 1 h)           │
  │       • subsequent → since lastProcessedTime                │
  │  5. List Warning events (filtered by namespace if set)      │
  │  6. For each event:                                         │
  │       a. Check shard ownership ──▶ skip if not ours         │
  │       b. Run enabled analyzers                              │
  │       c. Fingerprint the result                             │
  │       d. Check dedup cache ──────▶ skip if seen             │
  │       e. Dispatch enriched event via EventBridge             │
  │  7. Update status counters                                  │
  │  8. Requeue after pollInterval                              │
  └─────────────────────────────────────────────────────────────┘
```

### Analyzers

Analyzers implement a simple interface:

```go
type Analyzer interface {
    Name() string
    Analyze(ev *corev1.Event) *JetstormEvent
}
```

Each analyzer inspects a raw Kubernetes event and either returns `nil` (not relevant) or a `JetstormEvent` with severity, category, summary, and context.

Built-in analyzers:

| Analyzer | Detects | Severity |
|---|---|---|
| **CrashLoopAnalyzer** | Pods in CrashLoopBackOff | Critical |
| **SecretFailureAnalyzer** | ExternalSecret / SecretStore sync failures | Critical |
| **PVCIssueAnalyzer** | PersistentVolumeClaim provisioning or binding failures | Warning / Critical |

New analyzers can be added by implementing the interface and registering them in the controller setup.

### JetstormEvent

When an analyzer matches, it produces a `JetstormEvent` — an enriched payload that includes:

- **ID** — Deterministic FNV-64a hash for unique identification.
- **Severity** — Critical, Warning, or Info.
- **Category** — Machine-readable issue type (e.g. `CrashLoopBackOff`).
- **Summary** — Human-readable one-liner.
- **Reason** — Detailed explanation of the diagnosis.
- **OriginalEvent** — Snapshot of the original Kubernetes event.
- **Context** — Namespace, resource kind, resource name, and labels.

### Deduplication

A TTL-based in-memory cache prevents the same diagnosis from being emitted repeatedly. The cache key is a **fingerprint** derived from the event's scope, resource, and reason — deliberately excluding timestamps so that recurring instances of the same problem are suppressed until the TTL expires.

Defaults:

- TTL: 15 minutes (configurable via `--dedup-ttl`).
- Sweep: self-throttled, runs at most once per TTL/2.

## Sharding

Jetstorm supports horizontal scaling by partitioning event ownership across replicas using consistent hashing (FNV-32a).

```
hash(namespace + "/" + name) % totalShards == shardID
```

Each replica is assigned a `--shard-id` (zero-based) and told the `--total-shards` count. An event is only processed by the replica whose shard ID matches the hash. When `totalShards` is 1, sharding is effectively disabled and the single replica processes everything.

Sharding is applied both during reconciliation (before running analyzers) and in the event-to-Reasoner mapping function (to avoid unnecessary reconcile triggers).

## Controller Setup

The operator runs two controllers managed by `controller-runtime`:

| Controller | Watches | Owns |
|---|---|---|
| `ReasonerReconciler` | `Reasoner`, `Event` (Warning only) | — |
| `EventBridgeReconciler` | `EventBridge` | — |

The manager's cache is configured to filter Kubernetes Events at the informer level, only caching events with `Type: Warning`. This keeps memory usage proportional to the number of actionable events rather than all cluster events.

## Command-Line Flags

| Flag | Default | Purpose |
|---|---|---|
| `--dedup-ttl` | `15m` | Deduplication cache TTL |
| `--shard-id` | `0` | This replica's shard index |
| `--total-shards` | `1` | Total number of shards |
| `--metrics-bind-address` | `:8443` | Metrics endpoint |
| `--leader-elect` | `false` | Enable leader election |

## Project Layout

```
jetstorm/
├── api/v1alpha1/              CRD type definitions
│   ├── reasoner_types.go      Reasoner spec, status, and defaults
│   ├── eventbridge_types.go   EventBridge spec and status
│   └── groupversion_info.go   API group registration
├── cmd/
│   └── main.go                Entry point, manager and controller wiring
├── internal/
│   ├── controller/
│   │   ├── reasoner_controller.go     Core reconciliation loop
│   │   ├── eventbridge_controller.go  Kafka bridge reconciler
│   │   ├── sharding.go                Consistent-hash shard filter
│   │   └── conditions.go             Status condition helpers
│   └── events/
│       ├── types.go            JetstormEvent, severity, fingerprinting
│       ├── cache.go            TTL deduplication cache
│       └── analyzers.go        Built-in analyzer implementations
└── config/                    Kustomize manifests (CRDs, RBAC, samples)
```
