# KEP-9734: Historical Borrowing Fair Sharing

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [Terminology](#terminology)
  - [User Stories](#user-stories)
    - [Story 1: A week-long burst leaves no priority for a peer that stayed idle](#story-1-a-week-long-burst-leaves-no-priority-for-a-peer-that-stayed-idle)
    - [Story 2: A long-running borrower and a new borrower tie at equal current borrowing](#story-2-a-long-running-borrower-and-a-new-borrower-tie-at-equal-current-borrowing)
    - [Story 3: A sub-cohort that drains one child queue loses its borrowing memory](#story-3-a-sub-cohort-that-drains-one-child-queue-loses-its-borrowing-memory)
    - [Story 4: Admins want to tune half-life before changing scheduling decisions](#story-4-admins-want-to-tune-half-life-before-changing-scheduling-decisions)
  - [Notes](#notes)
  - [Risks and Mitigations](#risks-and-mitigations)
    - [Setting <code>borrowingHalfLifeTime</code> or <code>borrowingHistoryWeight</code> too high slows recovery after a burst](#setting-borrowinghalflifetime-or-borrowinghistoryweight-too-high-slows-recovery-after-a-burst)
    - [Short <code>borrowingSamplingInterval</code> increases API server write load](#short-borrowingsamplinginterval-increases-api-server-write-load)
    - [Users editing <code>historicalBorrowingStatus</code> can game fair sharing](#users-editing-historicalborrowingstatus-can-game-fair-sharing)
- [Design Details](#design-details)
  - [API](#api)
    - [Configuration API](#configuration-api)
    - [ClusterQueue and Cohort Status API](#clusterqueue-and-cohort-status-api)
  - [Validation](#validation)
  - [Handling](#handling)
    - [Periodic sampling and exponential decay](#periodic-sampling-and-exponential-decay)
    - [Effective borrowing and DRS calculation](#effective-borrowing-and-drs-calculation)
    - [Preemption strategies and oscillation protection](#preemption-strategies-and-oscillation-protection)
    - [State persistence, high availability, and disabling](#state-persistence-high-availability-and-disabling)
    - [Observability](#observability)
  - [Feature interactions](#feature-interactions)
  - [Test Plan](#test-plan)
    - [Prerequisite testing updates](#prerequisite-testing-updates)
    - [Unit tests](#unit-tests)
    - [Integration tests](#integration-tests)
    - [e2e tests](#e2e-tests)
  - [Graduation Criteria](#graduation-criteria)
    - [Alpha](#alpha)
    - [Beta](#beta)
    - [Stable](#stable)
- [Implementation History](#implementation-history)
- [Drawbacks](#drawbacks)
- [Alternatives](#alternatives)
  - [Replace current borrowing with pure EMA plus an admission entry penalty](#replace-current-borrowing-with-pure-ema-plus-an-admission-entry-penalty)
  - [Use <code>max(currentBorrowing, decayedBorrowing)</code>](#use-maxcurrentborrowing-decayedborrowing)
  - [Predictive preemption projection (<code>preemptionProjectionHorizon</code>) and mandatory <code>minAdmitDuration</code>](#predictive-preemption-projection-preemptionprojectionhorizon-and-mandatory-minadmitduration)
  - [Decay only at <code>ClusterQueue</code> leaves and sum up the tree on read](#decay-only-at-clusterqueue-leaves-and-sum-up-the-tree-on-read)
  - [Extend Admission Fair Sharing to cohorts](#extend-admission-fair-sharing-to-cohorts)
<!-- /toc -->

## Summary

This KEP adds an optional `HistoricalBorrowing` strategy to cohort-level Fair Sharing ([KEP-1714](../1714-fair-sharing/README.md)).
With this strategy, Dominant Resource Share (DRS) ordering and preemption use a half-life decayed average of past borrowing together with current borrowing across `ClusterQueue`s and `Cohort`s.
`Borrowing` stays the default strategy.

## Motivation

Currently, cohort-level Fair Sharing ([KEP-1714](../1714-fair-sharing/README.md)) calculates each `ClusterQueue` or `Cohort` share from current borrowing only.
As soon as a `ClusterQueue` finishes a week-long burst that used 80% of a shared `Cohort`, its DRS drops to `0`.
At that point, it looks the same as a peer `ClusterQueue` that was idle for months.

When `ClusterQueue`s or `Cohort`s compete for shared capacity:

- A queue that just finished a large burst immediately gets the same admission and preemption priority as a queue that did not borrow at all.
- Two queues currently borrowing the same amount have the same share, even if one borrowed for days and the other started a minute ago.
- Admission Fair Sharing ([KEP-4136](../4136-admission-fair-sharing/README.md)) decays past usage only across `LocalQueue`s inside one `ClusterQueue`, not across `ClusterQueue`s or `Cohort`s.

### Goals

- Penalize recent heavy borrowing above quota when ordering admissions and choosing preemption victims across `ClusterQueue`s and `Cohort`s.
- Let idle or light-borrowing queues borrow more shared capacity than recent heavy borrowers while catching up, without losing nominal-quota protection or causing back-and-forth preemptions every sampling interval.
- Save decayed borrowing in `ClusterQueue` and `Cohort` status and expose it as Prometheus metrics, so history survives `kueue-controller-manager` restarts and admins can test settings in shadow mode first.

### Non-Goals

- Change the default `Borrowing` strategy.
- Change how Admission Fair Sharing ([KEP-4136](../4136-admission-fair-sharing/README.md)) works across `LocalQueue`s inside one `ClusterQueue`.
- Store full time-series history or provide billing-grade usage reports.

## Proposal

Add `strategy` (`Borrowing` or `HistoricalBorrowing`) and `historicalBorrowing` under `fairSharing` in the Kueue `Configuration`.
When `HistoricalBorrowing` is enabled, `kueue-controller-manager` samples each `ClusterQueue` and `Cohort`'s current borrowing on a fixed interval and updates a half-life decayed average.
It saves this average in `status.fairSharing.historicalBorrowingStatus`, reports it in Prometheus gauges, and adds weighted decayed borrowing to current borrowing when computing DRS.

### Terminology

- **Current borrowing**: the amount of a resource a `ClusterQueue` or `Cohort` is using right now above its nominal subtree quota, summed across flavors.
- **Decayed borrowing**: the half-life exponentially decayed moving average of a `ClusterQueue` or `Cohort`'s past borrowing per resource.
- **Effective borrowing**: `currentBorrowing + k * decayedBorrowing`, where `k` is `borrowingHistoryWeight`. Kueue uses this value to compute DRS when `HistoricalBorrowing` is active.
- **Shadow mode**: setting `strategy: HistoricalBorrowing` with `borrowingHistoryWeight: "0"`. `kueue-controller-manager` still tracks, saves, and exports decayed borrowing in metrics, while DRS scoring stays the same as `Borrowing`.

### User Stories

#### Story 1: A week-long burst leaves no priority for a peer that stayed idle

Team A borrows all free GPUs in a shared `Cohort` for a week and finishes its batch.
Team A and Team B then submit new borrowing workloads at the same time.
Currently, both teams have `DRS = 0` after the burst ends, so Team A's new workloads get the same priority as Team B's.

With `HistoricalBorrowing`, Team A keeps a decayed borrowing penalty after its burst ends, so Team B's pending workloads are admitted first:

```yaml
apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
fairSharing:
  strategy: HistoricalBorrowing
  historicalBorrowing:
    borrowingHalfLifeTime: 24h
    borrowingSamplingInterval: 5m
    borrowingHistoryWeight: "1"
```

#### Story 2: A long-running borrower and a new borrower tie at equal current borrowing

Team A and Team B have equal nominal quotas and equal weights in the same `Cohort`.
Cohort preemption is enabled (`fairSharing.preemptionStrategies` set in `Configuration`, and `reclaimWithinCohort: Any` on the `ClusterQueue`s).
Team A has borrowed 16 GPUs for 24 hours, while Team B just started borrowing 16 GPUs.
When the `Cohort` is full and Team B needs 8 more GPUs, `Borrowing` sees equal shares and does not let Team B preempt Team A.

With `HistoricalBorrowing`, Team A's effective borrowing includes its past borrowing.
Team A's share after losing 8 GPUs stays higher than Team B's share after adding 8 GPUs, so Team B can preempt 8 GPUs from Team A and catch up:

```yaml
apiVersion: kueue.x-k8s.io/v1beta2
kind: ClusterQueue
metadata:
  name: team-a
spec:
  cohortName: shared-gpus
  fairSharing:
    weight: 1
  preemption:
    reclaimWithinCohort: Any
```

#### Story 3: A sub-cohort that drains one child queue loses its borrowing memory

An organization groups `ClusterQueue`s under department `Cohort`s (`dept-a` and `dept-b`) inside a root `Cohort`.
`dept-a` borrows heavily from `dept-b` through one child `ClusterQueue`, drains that queue, and then submits jobs to another `ClusterQueue` in `dept-a`.

Because `kueue-controller-manager` tracks decayed borrowing on each `Cohort` as well as each `ClusterQueue`, `dept-a` keeps its past borrowing penalty when compared against `dept-b`:

```yaml
apiVersion: kueue.x-k8s.io/v1beta2
kind: Cohort
metadata:
  name: dept-a
spec:
  parentName: org-root
  fairSharing:
    weight: 1
```

#### Story 4: Admins want to tune half-life before changing scheduling decisions

An admin wants to check how fast borrowing penalties build up and fade across production queues before letting history change admissions or preemptions.

Setting `borrowingHistoryWeight: "0"` turns on shadow mode, so admins can watch `kueue_cluster_queue_historical_borrowing` and `kueue_cohort_historical_borrowing` without changing scheduling order:

```yaml
apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
fairSharing:
  strategy: HistoricalBorrowing
  historicalBorrowing:
    borrowingHalfLifeTime: 24h
    borrowingHistoryWeight: "0"
```

### Notes

- After `kueue-controller-manager` was down or `HistoricalBorrowing` was turned off, the first sample decays saved `borrowedResources` across the full gap since `lastUpdate` and weights current borrowing across that same gap, matching [KEP-4136](../4136-admission-fair-sharing/README.md).
  If a burst started right before re-enabling the strategy after days off, that burst can get extra weight; admins can clear `status.fairSharing.historicalBorrowingStatus` while the strategy is disabled (or restart `kueue-controller-manager` after clearing) to start fresh.
- If a `ClusterQueue` or `Cohort` is deleted and recreated with the same name before `kueue-controller-manager` processes the delete event, the new object can keep the earlier in-memory history, which then decays as usual.

### Risks and Mitigations

#### Setting `borrowingHalfLifeTime` or `borrowingHistoryWeight` too high slows recovery after a burst

If `borrowingHalfLifeTime` is much longer than the workload burst cycle or `borrowingHistoryWeight` is set too high, a `ClusterQueue` that used idle capacity keeps a high DRS long after returning within quota.

Mitigation: Admins can test `borrowingHalfLifeTime` in shadow mode (`borrowingHistoryWeight: "0"`) using the historical borrowing metrics before raising `borrowingHistoryWeight`.
Workloads that fit inside the queue's own nominal quota are not affected, because history never marks a non-borrowing queue as borrowing.

#### Short `borrowingSamplingInterval` increases API server write load

Every sampling interval patches `status.fairSharing.historicalBorrowingStatus` on each `ClusterQueue` and `Cohort` that has active or decaying borrowing history, and retries inadmissible workloads in those cohorts.

Mitigation: `borrowingSamplingInterval` defaults to `5m`, must be at least `1s`, and skips status writes for queues and cohorts with no current borrowing and no remaining history.

#### Users editing `historicalBorrowingStatus` can game fair sharing

Anyone with `patch` or `update` access to `clusterqueues/status` or `cohorts/status` could clear their own queue's `historicalBorrowingStatus` or raise another queue's history to get higher priority.

Mitigation: Kueue's default RBAC gives `status` write access on `ClusterQueue` and `Cohort` only to `kueue-controller-manager`, not to viewer or editor roles.

## Design Details

The feature uses the `HistoricalBorrowingFairSharing` feature gate on `kueue-controller-manager` (Alpha in `v0.21`, disabled by default).

### API

#### Configuration API

Add `Strategy` and `HistoricalBorrowing` to `FairSharing` in `config.kueue.x-k8s.io/v1beta2`.
`kueue-controller-manager` reads these fields at startup, so changing them requires restarting `kueue-controller-manager`.

```go
type FairSharing struct {
	// preemptionStrategies indicates which constraints a preemption should satisfy.
	PreemptionStrategies []PreemptionStrategy `json:"preemptionStrategies"`

	// strategy selects what data feeds the dominant resource share (DRS) score
	// used for cohort-level ordering and preemption.
	// Possible values are:
	// - Borrowing: the DRS score reflects only instantaneous borrowing, i.e. the
	//   amount a ClusterQueue or Cohort currently uses above its nominal quota.
	//   This is the default.
	// - HistoricalBorrowing: the DRS score adds a weighted, half-life decayed
	//   average of past borrowing to instantaneous borrowing, so a ClusterQueue
	//   or Cohort that borrowed recently keeps paying a share penalty for a while
	//   after it stops. LessThanInitialShare must also pass on current borrowing
	//   alone, so history never breaks a tie.
	//   Requires the HistoricalBorrowingFairSharing feature gate to be enabled
	//   and historicalBorrowing to be set.
	// +optional
	Strategy DRSStrategy `json:"strategy,omitempty"`

	// historicalBorrowing configures the half-life decay for cohort-level
	// historical borrowing. It is required when strategy is HistoricalBorrowing and
	// must be unset otherwise.
	// +optional
	HistoricalBorrowing *HistoricalBorrowingConfig `json:"historicalBorrowing,omitempty"`
}

// DRSStrategy selects the data source for the dominant resource share score.
// +enum
type DRSStrategy string

const (
	// DRSStrategyBorrowing computes DRS from instantaneous borrowing only.
	DRSStrategyBorrowing DRSStrategy = "Borrowing"
	// DRSStrategyHistoricalBorrowing folds half-life decayed historical borrowing into DRS.
	DRSStrategyHistoricalBorrowing DRSStrategy = "HistoricalBorrowing"
)

type HistoricalBorrowingConfig struct {
	// borrowingHalfLifeTime is the time after which a past borrowing sample
	// contributes half as much to the decayed borrowing average. Larger values
	// make the share penalty fade more slowly after borrowing stops.
	// Saved history is reused when the strategy is enabled again; clear
	// status.fairSharing.historicalBorrowingStatus while the strategy is disabled
	// (or restart kueue-controller-manager after clearing) to start fresh.
	// Must be greater than zero. Required when strategy is HistoricalBorrowing.
	// +required
	BorrowingHalfLifeTime metav1.Duration `json:"borrowingHalfLifeTime"`

	// borrowingSamplingInterval is how often kueue-controller-manager samples
	// current borrowing and folds it into the decayed borrowing average. Each
	// sample writes the status of every ClusterQueue and Cohort with remembered
	// borrowing, so short intervals increase API server load. Each status write
	// also retries the inadmissible workloads in its cohort tree.
	// Defaults to 5min. Must be at least 1s.
	// +optional
	BorrowingSamplingInterval metav1.Duration `json:"borrowingSamplingInterval,omitempty"`

	// borrowingHistoryWeight (k) controls how strongly past borrowing influences
	// the dominant resource share (DRS) relative to current borrowing:
	// `effectiveBorrowing = currentBorrowing + k * decayedBorrowing`.
	// When an idle ClusterQueue (decayed borrowing 0) contends with an
	// equal-weight ClusterQueue whose decayed borrowing is `H`, the idle queue
	// can borrow `k * H` more before their DRS scores equalize.
	// Sample values:
	// - `0`: disables the historical penalty so DRS scoring matches the
	//   `Borrowing` strategy, while history is still sampled, persisted, and
	//   reported in metrics (shadow mode).
	// - `0.5`: gentle catch-up; each unit of decayed borrowing counts as half a
	//   unit of current borrowing.
	// - `1` (default): 1-for-1 catch-up; each unit of decayed borrowing counts the
	//   same as 1 unit of current borrowing.
	// - `2` to `10`: aggressive catch-up; past borrowers yield `k * H` of borrowable
	//   capacity so light or new borrowers catch up faster.
	//
	// Must be in the range [0, 10]. Defaults to 1.
	// +optional
	BorrowingHistoryWeight *resource.Quantity `json:"borrowingHistoryWeight,omitempty"`
}
```

#### ClusterQueue and Cohort Status API

Add `HistoricalBorrowingStatus` to `FairSharingStatus` in `kueue.x-k8s.io/v1beta2` (used by `ClusterQueue.status.fairSharing` and `Cohort.status.fairSharing`).
`kueue-controller-manager` writes `HistoricalBorrowingStatus` through the `status` subresource, and clients should not edit it.

```go
type FairSharingStatus struct {
	// weightedShare represents the maximum of the ratios of usage
	// above nominal quota to the lendable resources in the
	// Cohort, among all the resources provided by the Node, and
	// divided by the weight. If zero, it means that the usage of
	// the Node is below the nominal quota. If the Node has a
	// weight of zero and is borrowing, this will return
	// 9223372036854775807, the maximum possible share value.
	// +required
	WeightedShare int64 `json:"weightedShare"`

	// historicalBorrowingStatus holds the decayed borrowing average used by the
	// HistoricalBorrowing fair sharing strategy. It is managed by Kueue and only
	// populated when the HistoricalBorrowingFairSharing feature gate is enabled and
	// fairSharing.strategy is HistoricalBorrowing. It is persisted so the decayed
	// average survives kueue-controller-manager restarts and should not be edited
	// by clients.
	// +optional
	HistoricalBorrowingStatus *HistoricalBorrowingStatus `json:"historicalBorrowingStatus,omitempty"`
}

// HistoricalBorrowingStatus holds the persisted, half-life decayed borrowing
// average per resource name.
type HistoricalBorrowingStatus struct {
	// borrowedResources is the decayed borrowing average per resource name, in the
	// same units as the resource's quota.
	// +required
	BorrowedResources corev1.ResourceList `json:"borrowedResources,omitempty"`

	// lastUpdate is the time borrowedResources was last sampled. It is used to
	// apply decay for the elapsed time since the previous sample, including time
	// kueue-controller-manager was not running.
	// +required
	LastUpdate metav1.Time `json:"lastUpdate"`
}
```

### Validation

Configuration defaulting runs before validation when `fairSharing.historicalBorrowing` is set:

- `borrowingSamplingInterval` defaults to `5m` if zero.
- `borrowingHistoryWeight` defaults to `"1"` if unset.

Configuration validation rejects:

- `fairSharing.strategy` values other than `""`, `Borrowing`, or `HistoricalBorrowing`.
- `fairSharing.strategy: HistoricalBorrowing` when the `HistoricalBorrowingFairSharing` feature gate is disabled.
- `fairSharing.strategy: HistoricalBorrowing` when `fairSharing.historicalBorrowing` is nil.
- `fairSharing.historicalBorrowing` set when `fairSharing.strategy` is `""` or `Borrowing`.
- `borrowingHalfLifeTime <= 0`.
- `borrowingSamplingInterval < 1s`.
- `borrowingHistoryWeight < 0`, `borrowingHistoryWeight > 10`, or a value that is not a finite number.

### Handling

#### Periodic sampling and exponential decay

For each `ClusterQueue` and explicit `Cohort` that has a parent `Cohort`, current borrowing for resource `r` sums usage above the node's subtree quota across flavors:

```text
currentBorrowing(r) = sum over flavors f of r of max(0, usage(f) - subtreeQuota(f))
```

A node without a parent `Cohort` cannot borrow, so its `currentBorrowing(r)` is `0` while any earlier history decays toward `0`.

Every `borrowingSamplingInterval`, `kueue-controller-manager` updates each node's decayed borrowing using the `elapsed` time since its previous sample:

```text
alpha               = 1 - 0.5^(elapsed / borrowingHalfLifeTime)
decayedBorrowing(r) = (1 - alpha) * previousDecayedBorrowing(r) + alpha * currentBorrowing(r)
```

`kueue-controller-manager` keeps fractional values across samples so small per-tick updates on whole-unit resources (such as GPUs when `borrowingHalfLifeTime` is much larger than `borrowingSamplingInterval`) do not round down to zero.
Saved `borrowedResources` entries use decimal `resource.Quantity` values in the resource's standard API unit.
When `currentBorrowing(r) == 0` and `decayedBorrowing(r)` drops below a small threshold near zero, that resource entry is removed.
Once no resources remain, `historicalBorrowingStatus` is set to `nil`.

#### Effective borrowing and DRS calculation

When `fairSharing.strategy` is `HistoricalBorrowing`, the DRS for a node with positive fair-sharing weight adds weighted decayed borrowing to current borrowing:

```text
effectiveBorrowing(r) = currentBorrowing(r) + k * decayedBorrowing(r)
share(r)              = effectiveBorrowing(r) / lendable(r)
weightedShare         = max over r of (share(r) / fairWeight)
```

where `k` is `borrowingHistoryWeight` (default `1`).
Ties across resources with equal `share(r)` break alphabetically by resource name, matching `Borrowing`.

Because `currentBorrowing(r)` has full weight `1` right away, admitting a borrowing workload raises the DRS of the queue and its borrowing ancestors in the same scheduling cycle, with no separate entry-penalty tracking.
Removing a candidate victim during preemption also lowers the target's DRS right away.

#### Preemption strategies and oscillation protection

Under `Borrowing`, shares change only on admission or eviction, so once queue `P` preempts queue `T`, `T` cannot preempt `P` back (the Fair Sharing no-loop proof).
Under `HistoricalBorrowing`, `decayedBorrowing` changes on every sample while jobs run: a running borrower's share rises while a waiting peer's share falls.
Because of this, `LessThanOrEqualToFinalShare` (S2-a) and `LessThanInitialShare` (S2-b) must work differently.

For two equal-weight peers (different weights divide by `fairWeight`), let `cur_P'` be `P`'s `currentBorrowing` after admitting the new job, `cur_T` and `cur_T'` be `T`'s `currentBorrowing` before and after removing the victim, and `hist_P`, `hist_T` be their `decayedBorrowing`:

- **`LessThanOrEqualToFinalShare` (S2-a) checks `cur_P' + k * hist_P <= cur_T' + k * hist_T` (which is `cur_P' - cur_T' <= k * (hist_T - hist_P)`):**
  - *Why it cannot also require `cur_P' <= cur_T'`:* To catch up, a queue with lower history needs to borrow more than half while the heavy past borrower drops below half (in Story 2, `cur_P' = 24 > cur_T' = 8`, allowed because `k * (hist_T - hist_P) >= 16`). Requiring `cur_P' <= cur_T'` would block catch-up past a 50/50 split.
  - *Why it does not ping-pong every tick:* Adding the new workload to `cur_P'` and removing the victim from `cur_T'` creates a full workload-sized step gap. Suppose two zero-quota queues compete for `1` shared GPU with `1`-GPU jobs (`cur_P' = 1`, `cur_T' = 0`). S2-a needs `k * (hist_T - hist_P) >= 1`: for `k <= 1` (`hist_T < 1`), S2-a never triggers. For `k > 1` (for example `k = 2`, needing `hist_T - hist_P >= 0.5`) or smaller multi-GPU jobs, `T` cannot preempt `P` back until `hist_P` grows past `hist_T` by that full gap, which takes `borrowingHalfLifeTime` (hours or days), not `borrowingSamplingInterval` (minutes).
- **`LessThanInitialShare` (S2-b) requires both `cur_P' + k * hist_P < cur_T + k * hist_T` and `cur_P' < cur_T`:**
  - *Why S2-b needs `cur_P' < cur_T`:* S2-b exists in [KEP-1714](../1714-fair-sharing/README.md) so a smaller job (`cur_P' < cur_T`) can preempt one large victim when removing that victim would overshoot S2-a (`cur_P' > cur_T'`). Because S2-b does not subtract the victim on `T`'s side, there is no step gap when `cur_P' == cur_T`. Without `cur_P' < cur_T`, in the `1`-GPU example (`cur_P' = 1`, `cur_T = 1`), one sample gives the running queue `hist_T = alpha > 0` while `hist_P = 0` (`1 < 1 + k * alpha`), and two samples later `hist_P > hist_T` flips it back, preempting back and forth every 1 to 2 samples.
  - *What keeping both checks gives:* Smaller jobs can still preempt large victims (`cur_P' < cur_T`), history still blocks S2-b when `P` is the heavier past borrower, and history alone never breaks a tie at equal current borrowing.

Three protections work together to prevent preemption loops and update the Fair Sharing no-loop guarantee:

1. **Immediate `currentBorrowing` update:** `currentBorrowing` has full weight `1` on admission and victim removal while `decayedBorrowing` stays fixed between samples, so a preempted job can never preempt back right away.
2. **Current-borrowing check on S2-b:** Stops tiny one-sample history differences from ping-ponging jobs when `cur_P' >= cur_T`.
3. **Workload-sized gap on S2-a:** Requires `k * (hist_T - hist_P)` to cover the full `cur_P' - cur_T'` step, so queues only trade shared capacity over `borrowingHalfLifeTime`, not every sample.

#### State persistence, high availability, and disabling

- When `kueue-controller-manager` sees a `ClusterQueue` or `Cohort` (including after a restart), it loads decayed borrowing from `status.fairSharing.historicalBorrowingStatus` if set, or starts at zero for new objects.
- Only the leader replica samples the EMA and patches `status.fairSharing.historicalBorrowingStatus`.
  If a status patch fails or conflicts, retrying it does not decay the same interval twice.
- Non-leader replicas update their in-memory history from `status.fairSharing.historicalBorrowingStatus` changes (including clearing history when status becomes `nil`), so a new leader starts with warm state and followers never write status.
- When `historicalBorrowingStatus` changes on a `ClusterQueue` or `Cohort`, `kueue-controller-manager` retries inadmissible workloads in that cohort tree so waiting jobs can schedule or preempt once shares change.
- Deleting a `Cohort` clears its historical borrowing even if child queues still reference its name as an implicit parent `Cohort`.
- When `fairSharing.strategy` is `Borrowing` (whether `HistoricalBorrowingFairSharing` is on or off), `kueue-controller-manager` does not sample or write `historicalBorrowingStatus`, stops reporting historical borrowing metrics, and ignores any saved `historicalBorrowingStatus` values.

#### Observability

- **Status:** `ClusterQueue.status.fairSharing` and `Cohort.status.fairSharing` show `historicalBorrowingStatus` (`borrowedResources` and `lastUpdate`) together with `weightedShare` (which includes `decayedBorrowing` when `borrowingHistoryWeight > 0`).
- **Metrics:** When `HistoricalBorrowing` is active (including shadow mode with `borrowingHistoryWeight: "0"`), `kueue-controller-manager` exports per-resource Prometheus gauges in the resource's standard API unit and clears them when history decays away or the object is deleted:
  - `kueue_cluster_queue_historical_borrowing` with labels `cluster_queue`, `resource`, `replica_role`, plus custom `ClusterQueue` labels (when ClusterQueue resource metrics are enabled).
  - `kueue_cohort_historical_borrowing` with labels `cohort`, `resource`, `replica_role`, plus custom `Cohort` labels.

### Feature interactions

| Feature | Behavior with `HistoricalBorrowing` |
|---|---|
| `FairSharingPrioritizeNonBorrowing` ([KEP-1714](../1714-fair-sharing/README.md)) | Decayed borrowing only raises the DRS score and never marks a node as borrowing. Whether a `ClusterQueue` or `Cohort` counts as borrowing depends on `currentBorrowing` alone, so workloads within nominal quota keep their priority and cannot be preempted by fair sharing. |
| `FairSharingPreemptWithinNominal` | Unchanged. Reclaiming nominal quota skips DRS checks. |
| `LessThanOrEqualToFinalShare` (S2-a) and `LessThanInitialShare` (S2-b) ([KEP-1714](../1714-fair-sharing/README.md)) | S2-a compares history-adjusted shares directly, while S2-b must pass both with history and on `currentBorrowing` alone. See [Preemption strategies and oscillation protection](#preemption-strategies-and-oscillation-protection) for why they differ and how loops are prevented. |
| `FairSharingReevaluatePreemptionCandidates` and `FairSharingVerifyFinalTargets` | Compatible. Both use the history-adjusted DRS during candidate selection and final target checks. |
| Zero fair-sharing weight (`fairSharing.weight: 0`) | A weight-`0` node gets an infinite share only while it is currently borrowing. Leftover `decayedBorrowing` alone leaves a non-borrowing weight-`0` node at share `0`. |
| Hierarchical `Cohort`s ([KEP-79](../79-hierarchical-cohorts/README.md)) | Both `ClusterQueue`s and explicit `Cohort`s track and save their own `historicalBorrowingStatus`. Admission ordering and almost-LCA preemption compare history-adjusted DRS at each level of the tree. |
| `FairSharingRefill` ([KEP-14596](../14596-fair-sharing-refill/README.md)) | Compatible. Mid-cycle refills recompute DRS using the updated `currentBorrowing` plus `decayedBorrowing`. |
| Admission Fair Sharing ([KEP-4136](../4136-admission-fair-sharing/README.md)) | Independent and compatible. Admission Fair Sharing orders `LocalQueue`s inside one `ClusterQueue` by decayed total usage, while `HistoricalBorrowing` orders and preempts across `ClusterQueue`s and `Cohort`s by decayed borrowing above quota. |
| Quota updates and `DynamicQuotaOrchestration` ([KEP-12382](../12382-dynamic-quota-orchestration/README.md)) | Quota changes update `currentBorrowing` from the next sample onward without rescaling saved `borrowedResources`. |

### Test Plan

[x] I/we understand the owners of the involved components may require updates to
existing tests to make this code solid enough prior to committing the changes necessary
to implement this enhancement.

#### Prerequisite testing updates

Update the fair-sharing integration test setup to accept a custom `FairSharing` config so tests can set `strategy`, `borrowingHalfLifeTime`, `borrowingSamplingInterval`, and `borrowingHistoryWeight`.

#### Unit tests

- Config defaulting and validation for `strategy`, `historicalBorrowing` limits, and the `HistoricalBorrowingFairSharing` feature gate.
- Half-life decay math, fractional precision on whole-unit resources, clearing status to `nil` after full decay, and `Quantity` round-trip formatting.
- Effective borrowing and DRS ordering across `borrowingHistoryWeight` values (`0`, `0.5`, `1`, `2`), hierarchical `Cohort`s, weight-`0` nodes, and the `LessThanInitialShare` current-borrowing check.
- Leader sampling without double decay on retried writes, follower status sync (including `nil` cleanup), `Cohort` delete cleanup, inadmissible-workload retry calls, and Prometheus gauge updates and cleanup.

#### Integration tests

- Admission ordering across `ClusterQueue`s and across `Cohort`s after an earlier burst, while keeping nominal-quota priority for the past borrower.
- Catch-up borrowing under `borrowingHistoryWeight` (`k = 0`, `1`, and `2`).
- Preemption victim choice between `ClusterQueue`s and between `Cohort`s when current borrowing is equal and past borrowing differs, including retrying waiting inadmissible workloads on later samples.
- No preemption ping-pong under `LessThanInitialShare` when two queues have equal current borrowing and only history differs.
- Weight-`0` `ClusterQueue` with past borrowing protected within its nominal quota.
- Decay of `historicalBorrowingStatus` to `nil` after borrowing stops, and restoring saved `historicalBorrowingStatus` across a restart.

#### e2e tests

No new e2e tests are needed because `HistoricalBorrowing` only changes control-plane scheduling, status updates, and Prometheus metrics, which are already tested against a real `kube-apiserver` and `etcd` in the single-cluster integration suite.

### Graduation Criteria

#### Alpha

- Feature gate `HistoricalBorrowingFairSharing` disabled by default.
- Config, `ClusterQueue` and `Cohort` status updates, and Prometheus historical-borrowing gauges implemented with defaulting and validation.
- Unit and integration tests passing in CI.

#### Beta

- `HistoricalBorrowingFairSharing` enabled by default.
- User docs and config examples (including shadow mode) published on the Kueue website.
- Positive feedback from users and all reported bugs fixed.
- Revisit with user feedback whether horizon-based preemption damping or minimum runtime rules are needed under heavy contention (see [Alternatives](#alternatives)).

#### Stable

- At least two releases in Beta with no major bugs or API changes needed.
- `HistoricalBorrowingFairSharing` promoted to GA and locked to `true`.

## Implementation History

- 2026-03-05: Initial KEP draft ([#9737](https://github.com/kubernetes-sigs/kueue/pull/9737)).
- 2026-11-09: Updated design to `currentBorrowing + k * decayedBorrowing`, score-only history, `LessThanInitialShare` current-borrowing check, and Prometheus gauges.

## Drawbacks

- Adds a second DRS strategy and three settings under `fairSharing.historicalBorrowing` for admins to understand.
- Periodic status updates add API server writes proportional to the number of `ClusterQueue`s and `Cohort`s with active or decaying borrowing history.

## Alternatives

### Replace current borrowing with pure EMA plus an admission entry penalty

An earlier draft replaced `currentBorrowing` with `decayedBorrowing` and added an entry penalty (`alpha * deltaBorrowing`) on admission.
With a `5m` sample interval and `24h` half-life (`alpha ≈ 0.0024`), new borrowing was scaled down ~400x until the next sample, letting a queue burst heavily before its score moved.
It also stopped victim removal from lowering the target's post-removal share during preemption (`S2-a` behaved like `S2-b`) and needed separate entry-penalty tracking across the cohort tree.
Using `currentBorrowing + k * decayedBorrowing` avoids all three problems.

### Use `max(currentBorrowing, decayedBorrowing)`

A `max` formula raises a queue's score only while its current borrowing is below its decayed average.
Once a heavy past borrower starts borrowing at its old level again, `max` gives it the exact same score as a new borrower at that level, so the new borrower cannot catch up.

### Predictive preemption projection (`preemptionProjectionHorizon`) and mandatory `minAdmitDuration`

The earlier pure-EMA draft needed forward score projection and a required `minAdmitDuration` because `S2-a` behaved like `S2-b` and made two queues preempt each other every two samples.
With `currentBorrowing + k * decayedBorrowing` and the current-borrowing check on `LessThanInitialShare`, history alone never triggers `S2-b` preemption at equal current borrowing.
Horizon-based damping can be revisited for Beta if users still see churn under heavy contention.

### Decay only at `ClusterQueue` leaves and sum up the tree on read

Tracking history only on `ClusterQueue`s avoids `Cohort` status writes, but a sub-`Cohort` that drains one child `ClusterQueue` and bursts on a sibling `ClusterQueue` would lose its cohort-level history if the first queue is deleted or moved.

### Extend Admission Fair Sharing to cohorts

Admission Fair Sharing ([KEP-4136](../4136-admission-fair-sharing/README.md)) decays total usage instead of borrowing above quota, and it only orders admissions without guiding cohort-level DRS preemption.
