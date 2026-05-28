# KEP-9734: Historical Borrowing Fair Sharing



- [Summary](#summary)
- [Motivation](#motivation)
  - [DRS limitations that historical borrowing addresses](#drs-limitations-that-historical-borrowing-addresses)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [Historical borrowing computation](#historical-borrowing-computation)
  - [Entry penalty](#entry-penalty)
  - [Interaction with Admission Fair Sharing](#interaction-with-admission-fair-sharing)
  - [User Stories](#user-stories)
    - [Story 1: bursty tenants with weekly budgets](#story-1-bursty-tenants-with-weekly-budgets)
    - [Story 2: post-burst priority](#story-2-post-burst-priority)
    - [Story 3: leniency for new borrowers](#story-3-leniency-for-new-borrowers)
  - [Risks and Mitigations](#risks-and-mitigations)
- [Design Details](#design-details)
  - [API changes](#api-changes)
    - [Kueue configuration](#kueue-configuration)
    - [Fair sharing status](#fair-sharing-status)
  - [Historical borrowing computation (math)](#historical-borrowing-computation-math)
  - [Entry penalty (math and rollup)](#entry-penalty-math-and-rollup)
  - [DominantResourceShare with strategy delegation](#dominantresourceshare-with-strategy-delegation)
  - [Per-node borrowing tracking](#per-node-borrowing-tracking)
  - [State persistence](#state-persistence)
  - [Preemption behavior](#preemption-behavior)
  - [Preemption frequency bounds](#preemption-frequency-bounds)
    - [Control-theory perspective](#control-theory-perspective)
  - [Test Plan](#test-plan)
    - [Unit Tests](#unit-tests)
    - [Integration tests](#integration-tests)
  - [Performance Impact](#performance-impact)
  - [Graduation Criteria](#graduation-criteria)
    - [Alpha](#alpha)
    - [Beta](#beta)
- [Notes](#notes)
- [Implementation History](#implementation-history)
- [Drawbacks](#drawbacks)
- [Alternatives](#alternatives)



## Summary

This KEP adds a `HistoricalBorrowing` strategy for Dominant Resource Share
(DRS): instead of asking "who is borrowing the most right now?" it asks "who
has borrowed the most over time?". The decay mechanism from KEP-4136
(Admission Fair Sharing) is reused at the cohort level, while the DRS
aggregation from KEP-1714 stays unchanged. The strategy applies to every node
in the cohort tree, so flat and
[hierarchical cohorts](https://kueue.sigs.k8s.io/docs/concepts/cohort/) behave
the same way.

## Motivation

Kueue's cohort-level Fair Sharing (KEP-1714) uses DRS, a point-in-time metric.
KEP-1714 explicitly listed historical data as a non-goal but noted the design
should be "expandable to support history-based Fair Sharing without major
redesign." KEP-4136 added half-life decay but only inside a single CQ, not
across CQs in a cohort.

### DRS limitations that historical borrowing addresses

A CQ that hogs 80% of the cohort for a week gets `DRS = 0` the moment its
workloads finish, so it looks the same as a CQ that has been idle for months.
A tenant that has just used a lot can go idle briefly and immediately get
full scheduling and preemption priority back. There is no way today to
penalise recent heavy use.

### Goals

- Let admins use historical borrowing (not just current borrowing) to drive
both admission ordering and preemption choices across CQs in a cohort, so
the two stay consistent.
- Stop preemption from cycling back and forth under sustained contention.
Combined with KEP-9876's `minAdmitDuration`, every admitted workload also
gets a guaranteed minimum runtime before it becomes a fair-sharing
preemption candidate.
- Work alongside KEP-1714 and KEP-4136 rather than replacing them.

### Non-Goals

- Replace DRS. The two strategies coexist; borrowing remains the default.
- Change how Admission Fair Sharing (KEP-4136) works inside a single
ClusterQueue. This KEP works at the cohort level (between CQs); AFS works
inside a CQ. The two are independent and can both be on at the same time.
- Store time series data or provide billing-grade accounting.

## Proposal

A new DRS strategy — `HistoricalBorrowing` — replaces instantaneous borrowing
with half-life decayed borrowing as the *input* to the existing DRS
aggregation. Aggregation, weights and downstream code stay unchanged.

### Historical borrowing computation

For each fair-sharing node (CQ or sub-Cohort), Kueue tracks how much that
node has been borrowing above its own quota over time. The signal fades over
a configurable half-life. A node that stayed within its quota accumulates
nothing; a node that has been bursting into shared capacity keeps a memory
of that borrowing for a while. There is no extra config to set up — no
resource weights to pick. See
[Historical borrowing computation (math)](#historical-borrowing-computation-math)
for the EMA formulas.

### Entry penalty

When a workload is admitted, its node's historical borrowing is bumped up
right away. This stops a CQ that has just borrowed a lot from staying at the
front of the next preemption decision only because the sampler hasn't run
yet. Unlike KEP-4136 (which penalises total usage), the penalty here only
counts the *extra borrowing* the admission caused. So an admission that
fits inside a node's own quota costs nothing. In a hierarchical cohort the
bump also flows up to every ancestor whose borrowing grew. See
[Entry penalty (math and rollup)](#entry-penalty-math-and-rollup).

### Interaction with Admission Fair Sharing

AFS (KEP-4136) and historical borrowing work at different levels. AFS decays
total usage *inside* a CQ; this KEP decays
`max(0, usage - subtreeQuota)` at every fair-sharing node. AFS keeps working
exactly as today. If you only have one CQ and no cohort, only AFS applies
and this KEP does nothing.

### User Stories

#### Story 1: bursty tenants with weekly budgets

As a cluster admin on a shared GPU cluster, I want bursty teams to be able to
borrow heavily into unused capacity without being preempted on the spot, as
long as their cumulative usage over the week stays within their fair share.
Today, fair sharing preempts teams the moment they borrow above nominal, even
if they have been idle for days.

#### Story 2: post-burst priority

As a cluster admin with two departments sharing a cohort, after one
department drains a week-long batch I want the other department's pending
workloads to get priority for the next period — instead of both being treated
equally the moment the first department's workloads finish, which is what
fair sharing does today.

#### Story 3: leniency for new borrowers

Two teams currently borrow the same amount, but one has been borrowing for a
week and the other started five minutes ago. I want the new borrower treated
more leniently than the long-running one.

### Risks and Mitigations

- **Warm-up period.** When the strategy is switched on, historical
borrowing is seeded from current borrowing, so CQs that are already
over-borrowing start with sensible scores. Reaching steady state still
takes 1-2 half-lives, but the system is usable right away.
- **Strategy-switch hysteresis.** `Borrowing → HistoricalBorrowing` seeds
the EMA from current borrowing on the first sampling tick.
`HistoricalBorrowing → Borrowing` discards historical state — operators
should expect a clean slate on the way back, and a fresh warm-up if the
strategy is toggled on again later.
- **Two DRS strategies add complexity.** Both use the same DRS aggregation
and the same `DRS` struct; only the input differs.
- **Preemption could cycle under sustained contention.** Scores change over
time, so the "winner" can flip and trigger preemption in the other
direction. Two mechanisms prevent this: a predictive guard introduced by
this KEP that skips a preemption if it would just flip the scores back
within the projection window, and the hard `minAdmitDuration` floor from
KEP-9876. See [Preemption frequency bounds](#preemption-frequency-bounds).

## Design Details

### API changes

#### Kueue configuration

Add a `Strategy` field and an optional `HistoricalBorrowing` config block
to the existing `FairSharing` struct:

```go
type FairSharing struct {
    Enable               bool                  `json:"enable"`
    PreemptionStrategies []PreemptionStrategy  `json:"preemptionStrategies,omitempty"`

    // Strategy selects what data feeds the DRS score computation
    // for cohort-level ordering and preemption.
    // - Borrowing: instantaneous borrowing ratio (default).
    // - HistoricalBorrowing: half-life decayed borrowing over time.
    // +optional
    Strategy DRSStrategy `json:"strategy,omitempty"`

    // historicalBorrowing configures the half-life decay parameters for
    // cohort-level historical borrowing scoring.
    // Only used when Strategy = HistoricalBorrowing.
    // +optional
    HistoricalBorrowing *HistoricalBorrowingConfig `json:"historicalBorrowing,omitempty"`
}

type DRSStrategy string

const (
    DRSStrategyBorrowing           DRSStrategy = "Borrowing"
    DRSStrategyHistoricalBorrowing DRSStrategy = "HistoricalBorrowing"
)

type HistoricalBorrowingConfig struct {
    // borrowingHalfLifeTime is the time after which historical borrowing
    // decays by half. Defaults to 24h.
    // +optional
    BorrowingHalfLifeTime metav1.Duration `json:"borrowingHalfLifeTime"`

    // borrowingSamplingInterval is how often borrowing snapshots are
    // taken. Defaults to 5m.
    // +optional
    BorrowingSamplingInterval metav1.Duration `json:"borrowingSamplingInterval"`

    // preemptionProjectionHorizon is how far ahead to project DRS scores
    // when evaluating a preemption. If the preempting CQ's projected score
    // would exceed the target's within this horizon, the preemption is
    // skipped to avoid oscillation. Defaults to 3 × borrowingSamplingInterval.
    // +optional
    PreemptionProjectionHorizon *metav1.Duration `json:"preemptionProjectionHorizon,omitempty"`
}
```

`HistoricalBorrowingConfig` is kept separate from `admissionFairSharing`
because they work at different levels (cohort vs CQ) and track different
things (borrowing above quota vs total usage).

Defaults (applied when `Strategy = HistoricalBorrowing` and the
corresponding field is unset):

- `borrowingHalfLifeTime`: **24h**.
- `borrowingSamplingInterval`: **5m**.
- `preemptionProjectionHorizon`: `3 × borrowingSamplingInterval`.

If `HistoricalBorrowing` itself is `nil` while `Strategy =
HistoricalBorrowing`, the defaulter populates an empty struct so the
defaults above apply.

Validation rules:

- `borrowingHalfLifeTime > 0` if set. No lower bound — enforcing one
would make integration and e2e tests painful (`waitForPodsReady` did the
same).
- `borrowingSamplingInterval > 0` if set.
- `preemptionProjectionHorizon >= borrowingSamplingInterval` if set.
Projecting over less than one sampling tick would be a bug, not a tuning
choice.
- **Strategy coherence**:
  - `Strategy = HistoricalBorrowing` is only allowed when the
    `HistoricalBorrowing` block is set (or the defaulter has populated
    it).
  - `Strategy = Borrowing` with `HistoricalBorrowing != nil` is
    rejected — the config has no effect under `Borrowing` and is almost
    certainly a misconfiguration.
  - Unset `Strategy` defaults to `Borrowing`, preserving existing
    behavior on upgrade.
- When `Strategy = HistoricalBorrowing`, `minAdmitDuration` (from
KEP-9876) must be set. Webhook validation enforces this presence check;
the field's own validation is owned by KEP-9876.

Recommended values (not validated):

- `borrowingHalfLifeTime`: 4 hours to 7 days. Should be at least 5-6×
`borrowingSamplingInterval` so the EMA can keep up.

#### Fair sharing status

The shared `FairSharingStatus` struct (used by both
`ClusterQueue.status.fairSharing` and `Cohort.status.fairSharing`) gets an
optional `HistoricalBorrowingStatus`:

```go
type FairSharingStatus struct {
    WeightedShare             int64                      `json:"weightedShare"`
    HistoricalBorrowingStatus *HistoricalBorrowingStatus `json:"historicalBorrowingStatus,omitempty"`
}

type HistoricalBorrowingStatus struct {
    BorrowedResources corev1.ResourceList `json:"borrowedResources"`
    LastUpdate        metav1.Time         `json:"lastUpdate"`
}
```

Because the struct is shared, historical borrowing is visible at every
level of a hierarchical cohort with no extra API work. `WeightedShare`
keeps showing the score that's actually used for both strategies, so
existing dashboards still work. `HistoricalBorrowingStatus` is only filled
in when `Strategy = HistoricalBorrowing`, and it is load-bearing across
restarts (see [State persistence](#state-persistence)).

### Historical borrowing computation (math)

For each fair-sharing node, the EMA from KEP-4136 is reused:

```
borrowing(r)     = max(0, usage(r) - subtreeQuota(r))
borrowing_sum(r) = (1 - α) × previous_borrowing_sum(r) + α × borrowing(r)
α                = 1 - 0.5^(elapsed / halfLifeTime)
```

`subtreeQuota(r)` and `usage(r)` are the same per-node values the current
DRS already uses (see `resourceNode` in
[`pkg/cache/scheduler/resource_node.go`](https://github.com/kubernetes-sigs/kueue/blob/main/pkg/cache/scheduler/resource_node.go)).
At a CQ leaf, `subtreeQuota` is the CQ's nominal quota, so the formula
reduces to `max(0, usage - quota)`. At a Cohort, `subtreeQuota` is the
cohort's own quota plus the capacity its children lent up to it, and
`usage` is the sum of each child's usage above its `localQuota`. So
`borrowing` at a Cohort means "this subtree is using more than it owns at
this level" — the same meaning the current DRS uses.

Edge case: if `α = 1` (i.e. `samplingInterval >= halfLifeTime`) the EMA
collapses back to current-only DRS. Keeping `halfLifeTime` 5-6× the
sampling interval keeps `α` well under 1 in practice.

The score plugs into the existing max-ratio aggregation unchanged. Matching
`dominantResourceShare()` in
[pkg/cache/scheduler/fair_sharing.go](https://github.com/kubernetes-sigs/kueue/blob/main/pkg/cache/scheduler/fair_sharing.go),
borrowings are first summed per `ResourceName` across all flavors, then the
max ratio is taken over `ResourceName` (with a lexicographic tie-break on
the resource name for determinism), and `lendable(r)` is computed by
walking from the node's parent up to the root via `calculateLendable` (so
hierarchical comparisons stay scoped correctly):

```
borrowing[r.ResourceName] += historicalBorrowing(fr)        for each flavor fr of r
ratio(r)                  = borrowing[r] × 1000 / lendable(r)
score                     = max over r of (ratio(r) / fairWeight)
                            ties broken lexicographically on r
```

### Entry penalty (math and rollup)

The penalty reflects only the *increase in borrowing* caused by the admission:

```
newBorrowing(r) = max(0, currentUsage(r) + totalRequests(r) - subtreeQuota(r))
oldBorrowing(r) = max(0, currentUsage(r) - subtreeQuota(r))
penalty(r)      = α × (newBorrowing(r) - oldBorrowing(r))
```

If the node is already borrowing `r`, the difference simplifies to
`totalRequests(r)`. If the node is at or below quota, only the part of
the request that pushes it above quota counts. If the admission doesn't
cause any new borrowing for `r`, the penalty for `r` is zero.

The expression `currentUsage(r) + totalRequests(r)` matches the
`wlReq + Usage` form already used by `dominantResourceShare()` in
[pkg/cache/scheduler/fair_sharing.go](https://github.com/kubernetes-sigs/kueue/blob/main/pkg/cache/scheduler/fair_sharing.go)
when the caller injects a candidate workload. In other words, `usage(r)`
in the entry-penalty path is the **post-admission** usage, while `usage(r)`
in the sampling path (`wlReq = nil`) is the live cached value.

The DRS score always goes up after admission. As long as the node is
borrowing at least one resource — which is also the requirement for being a
preemption candidate — the penalty for that resource is positive, so the
score strictly increases.

In a hierarchical cohort, the same penalty is applied at every ancestor
whose `usage(r) - subtreeQuota(r)` grows. This mirrors
`accumulateFromChild` in
[`pkg/cache/scheduler/resource_node.go`](https://github.com/kubernetes-sigs/kueue/blob/main/pkg/cache/scheduler/resource_node.go).
If the admission fits inside a child's `localQuota`, no ancestor is bumped.
Otherwise every ancestor whose borrowing grew gets a proportional bump
before the next sampling tick.

### DominantResourceShare with strategy delegation

`dominantResourceShare()` in
[`pkg/cache/scheduler/fair_sharing.go`](https://github.com/kubernetes-sigs/kueue/blob/main/pkg/cache/scheduler/fair_sharing.go)
already runs against the `dominantResourceShareNode` interface, which both
`ClusterQueueSnapshot` and `CohortSnapshot` implement. We add a strategy
switch there: when `Strategy = HistoricalBorrowing`, it calls a small
`historicalBorrowingDRS()` helper that uses decayed borrowing as input. A
`HistoricalBorrowing` field is added to the shared `resourceNode`, filled
in during snapshot creation from each node's decayed
`max(0, usage - subtreeQuota)`.

Nothing else has to change. The scheduler tournament
([`fair_sharing_iterator.go`](https://github.com/kubernetes-sigs/kueue/blob/main/pkg/scheduler/fair_sharing_iterator.go))
and the preemption almost-LCA comparisons
([`fairsharing/target.go`](https://github.com/kubernetes-sigs/kueue/blob/main/pkg/scheduler/preemption/fairsharing/target.go),
[`least_common_ancestor.go`](https://github.com/kubernetes-sigs/kueue/blob/main/pkg/scheduler/preemption/fairsharing/least_common_ancestor.go))
just call `DominantResourceShare()` and get back the right score for the
chosen strategy, so hierarchical cohorts work out of the box. The existing
`DRS` struct and all its callers stay the same.

### Per-node borrowing tracking

A periodic sampling reconciler computes `max(0, usage(r) - subtreeQuota(r))`
for every fair-sharing node and applies the same EMA as AFS. It shares the
EMA primitives with KEP-4136 (AFS) after a small refactor of
[pkg/util/admissionfairsharing/admission_fair_sharing.go](https://github.com/kubernetes-sigs/kueue/blob/main/pkg/util/admissionfairsharing/admission_fair_sharing.go):

- Lift `calculateAlphaRate` to an exported helper (`CalculateAlphaRate`)
  so it can be called from the cohort-level reconciler.
- Generalise `CalculateEntryPenalty` to take
  `(totalRequests, halfLife, samplingInterval)` instead of an
  AFS-specific `*config.AdmissionFairSharing` struct, so AFS and
  historical borrowing call the same function. AFS callers are migrated
  in the same change.

This refactor is a precondition of the historical borrowing implementation
PR; it is mechanical and does not change AFS behavior. When the strategy is
switched on, each node's store is seeded from its current borrowing so it
doesn't start cold.

### State persistence

The in-memory `resourceNode` does not survive a Kueue manager restart, so
the EMA must be persisted. Otherwise a tenant could time bursts around
restarts to wipe their historical penalty.

- The sampling reconciler writes the per-resource EMA to
  `ClusterQueue.status.fairSharing.historicalBorrowingStatus` and
  `Cohort.status.fairSharing.historicalBorrowingStatus`, with
  `lastUpdate`, on every tick.
- On cache rebuild (manager start), each `resourceNode`'s historical
  borrowing is **seeded** from these status fields. If the status is
  absent (fresh CQ/Cohort, or the strategy was just switched on), the
  store seeds from current borrowing as before.
- This mirrors how AFS persists `LocalQueue.status.fairSharing` in
  [pkg/controller/core/localqueue_controller.go](https://github.com/kubernetes-sigs/kueue/blob/main/pkg/controller/core/localqueue_controller.go).

`HistoricalBorrowingStatus` is therefore part of the load-bearing path,
not just for display.

### Preemption behavior

Two filters work together to stop fair-sharing preemption from cycling.
Reclaim-within-cohort and within-CQ preemption are not affected. Removing
a workload does not immediately change the target CQ's score (this is
what we call inertia). As an analytical consequence, both
`LessThanOrEqualToFinalShare` (S2-a) and `LessThanInitialShare` (S2-b)
in
[pkg/scheduler/preemption/fairsharing/strategy.go](https://github.com/kubernetes-sigs/kueue/blob/main/pkg/scheduler/preemption/fairsharing/strategy.go)
reduce to the same predicate at runtime —
`target_share > preemptor_post_admission_share` — because the target's
score is unchanged by the candidate's removal. The code paths still
execute the configured strategies; this is a runtime-equivalence
observation, not a refactor. Candidates are still filtered to CQs that
are currently borrowing.

1. **`minAdmitDuration` filter (hard floor).** Provided by
   [KEP-9876](https://github.com/kubernetes-sigs/kueue/tree/main/keps/9876-cross-cluster-queue-preemption-guaranteed-runtime).
   A workload that has not yet been running for `minAdmitDuration` is not
   considered a fair-sharing preemption candidate. This KEP only requires
   that the field exists and is honored on the fair-sharing preemption
   path; the field, its admission timestamp semantics, and its validation
   all live in KEP-9876 (also declared under `requires:` in `kep.yaml`).
2. **Predictive preemption guard (adaptive).** Before preempting from CQ-B
  to admit to CQ-A, project DRS scores forward by
   `preemptionProjectionHorizon` (T):

   ```
   projected_A = (1 - α_T) × hist_borrowing_A + α_T × new_borrowing_A
   projected_B = (1 - α_T) × hist_borrowing_B + α_T × borrowing_after_removal_B
   α_T         = 1 - 0.5^(T / halfLifeTime)
   ```

   `hist_borrowing_A` is read **after** the entry penalty has been applied,
   so `projected_A` reflects the post-admission state. `α_T` is the
   continuous-time limit of repeatedly applying
   `α_S = 1 - 0.5^(S / halfLifeTime)` over `T / S` ticks with a constant
   new value; the EMA itself is discrete, sampled every
   `samplingInterval`. This treats the trajectory over `[now, now+T]` as a
   single sample with weight T.

   If `projected_A > projected_B`, the preemption would just flip the
   scores back inside the horizon — CQ-A would become the top borrower and
   get preempted in turn — so the preemption is skipped. This adjusts
   itself to workload size and score margin: a small workload that hardly
   shifts the scores passes; a large one that would cause an immediate flip
   is blocked. The guard is always on when `Strategy = HistoricalBorrowing`
   and assumes borrowing stays roughly steady over the horizon; see
   [Control-theory perspective](#control-theory-perspective) for when that
   assumption breaks.
   In hierarchical cohorts the projection compares the preempting and
   target nodes at their *almost-LCA* — the same nodes `ComputeShares` and
   `ComputeTargetShareAfterRemoval` in
   [`fairsharing/target.go`](https://github.com/kubernetes-sigs/kueue/blob/main/pkg/scheduler/preemption/fairsharing/target.go)
   already use, so the guard lines up with how shares are scoped today.

### Preemption frequency bounds

Current-only DRS holds no state, so it can't loop on its own. Historical
borrowing scores change over time as the EMA decays, so under sustained
contention the "winner" CQ will flip back and forth, and that flipping is
what gives every tenant a turn at the shared capacity. This is on purpose
— it's fairer than letting whichever workload was admitted first run
forever.

Without a guard, the flip period is **2 × `borrowingSamplingInterval`** no
matter what the half-life is: after each swap the running and idle CQ
scores end up within one entry-penalty step (α) of each other, and two
sampling ticks are always enough to cross over again. The `minAdmitDuration`
filter from KEP-9876 breaks the link between *how often* preemptions happen
and *what* the scheduler decides (the same idea as Slurm's
`PreemptExemptTime`). The scheduler can still pick a target; the filter
just spaces those decisions out over time. This is why this KEP **requires**
KEP-9876.

Inside a single scheduling cycle, two existing properties already prevent
A→B→A preemption: the entry penalty raises the preempting CQ's score
(monotonicity), and removing a workload doesn't immediately lower the
target CQ's score (inertia).

#### Control-theory perspective

The design lines up with a
[PID controller](https://en.wikipedia.org/wiki/Proportional%E2%80%93integral%E2%80%93derivative_controller)
where the error signal is "this CQ is borrowing more than its share":

- **P:** Current-only DRS (`Strategy = Borrowing`) reacts to borrowing
right now.
- **I:** Historical borrowing reacts to borrowing built up over time, via
EMA decay.
- **D:** The predictive guard reacts to the trend — it looks ahead and
blocks preemptions that would flip the scores back soon.

The predictive guard assumes borrowing stays steady over the projection
window. This is most accurate for long-running training jobs, which is also
where flipping is most expensive (wasted GPU-hours). For high-churn
inference workloads the assumption is weaker, but flipping is cheap there
because the workloads are short anyway. KEP-9876's `minAdmitDuration` sits
underneath as a hard floor, so workloads still get a minimum runtime even
when the steady-state assumption breaks.

### Test Plan

[x] I/we understand the owners of the involved components may require updates
to existing tests to make this code solid enough prior to committing the
changes necessary to implement this enhancement.

Tests for the `minAdmitDuration` field itself (validation, admission
timestamp anchor, candidate filtering) live in KEP-9876. The cases below
are the ones this KEP adds on top.

#### Unit Tests

- Historical borrowing computation, decay, and entry-penalty math
(addition + removal).
- Validation: when `Strategy = HistoricalBorrowing`, the webhook rejects
configs where `minAdmitDuration` (KEP-9876) is unset.
- Currently-borrowing filter under the historical-borrowing strategy.
- Predictive guard projection: scores and skip/proceed decisions across
workload sizes and score margins; `preemptionProjectionHorizon`
validation.

#### Integration tests

Extend the existing hierarchical fair-sharing tests in
[`test/integration/singlecluster/scheduler/fairsharing/fair_sharing_test.go`](https://github.com/kubernetes-sigs/kueue/blob/main/test/integration/singlecluster/scheduler/fairsharing/fair_sharing_test.go),
[`pkg/scheduler/scheduler_fs_test.go`](https://github.com/kubernetes-sigs/kueue/blob/main/pkg/scheduler/scheduler_fs_test.go),
and
[`pkg/scheduler/preemption/preemption_fair_test.go`](https://github.com/kubernetes-sigs/kueue/blob/main/pkg/scheduler/preemption/preemption_fair_test.go)
to cover:

- Cohort-level admission ordering and preemption targeting on historical
borrowing; decay over burst-then-idle scenarios.
- Predictive guard skips preemptions that would flip the scores back
inside the horizon, while letting non-flipping preemptions through.
- End-to-end interaction with the KEP-9876 filter under sustained
contention (workloads inside the runtime floor are not preempted, even
though their score would otherwise lose).
- Coexistence with KEP-4136; strategy switch from `Borrowing` to
`HistoricalBorrowing`.
- Hierarchical cohorts: cousin-CQ ordering uses the almost-LCA's score;
preemption descends toward the highest-scored sub-cohort; intermediate
cohorts retain memory after their CQs drain; entry-penalty rolls up.

### Performance Impact

Computing the historical borrowing score is O(R) per fair-sharing node —
about the same as the current DRS — with one float64 per resource per node
of extra memory. The sampling goroutine runs every
`borrowingSamplingInterval` and does one multiply per resource per node.
The entry penalty is O(R × depth) per admission, the same shape as the
existing `accumulateFromChild` walk. The predictive guard adds one O(R)
projection per preemption candidate. When `Strategy = Borrowing` (the
default), none of this code runs.

### Graduation Criteria

#### Alpha

- `HistoricalBorrowing` DRS strategy with per-node tracking (CQ and Cohort),
decay, and entry penalty for flat and hierarchical cohorts.
- Predictive preemption guard.
- Webhook validation requiring KEP-9876's `minAdmitDuration` to be set
when `Strategy = HistoricalBorrowing`.
- `FairSharingStatus.HistoricalBorrowingStatus` and metrics.
- Unit + integration tests.
- Feature gate: `HistoricalBorrowingFairSharing`.
- Depends on KEP-9876 reaching at least alpha in the same release.

#### Beta

- Positive feedback from alpha users; open questions resolved.
- Scalability testing with >100 CQs and >1k workloads.
- Documentation and migration guide.

## Notes

- **Quota mutations.** A change to `nominalQuota` takes effect on the
next sampling tick; the EMA itself is not rescaled. Reducing
`nominalQuota` while historical borrowing is non-zero will increase the
historical borrowing ratio against the new (smaller) denominator on the
next tick.

## Implementation History

(To be filled as implementation progresses.)

## Drawbacks

- **Two DRS strategies are more for users to learn.** Mitigated by
scenario-based documentation.
- **Warm-up period.** The store is seeded from current borrowing, but
reaching steady state still takes 1-2 half-lives.
- **More state in hierarchical cohorts.** One EMA per resource at every
Cohort node — the price of giving the inner cohort levels memory too.

## Alternatives

- **Keep DRS as it is.** Status quo. Doesn't fix the missing memory.
- **Weighted-sum aggregation** (`Σ resourceWeight(r) × historicalBorrowing(r)`).
Needs admin-set weights and changes how scoring works. Could be added
later if there's demand.
- **Build separate infrastructure for historical borrowing.** Rejected —
~500-800 lines of duplicated code vs ~200 with strategy delegation.
- **Extend KEP-4136 to cover cohorts.** Would only affect admission
ordering, not preemption targeting.
- **Rely only on KEP-9876's `minAdmitDuration`, with no predictive guard.**
Simpler, but `minAdmitDuration` doesn't know anything about workload
size: a small workload that barely moves the score gets the same
protection window as a large workload that would cause an immediate
flip. The predictive guard (introduced here) scales with workload size;
`minAdmitDuration` (from KEP-9876) sits underneath as a hard floor. See
[Control-theory perspective](#control-theory-perspective).
- **Decay only at CQ leaves and add up the tree on read.** Cheaper — no
per-Cohort EMA state — but a sub-cohort that drains its CQs goes back to
score 0 right away. That's the same gap at the cohort level that this
KEP exists to fix at the CQ level.

