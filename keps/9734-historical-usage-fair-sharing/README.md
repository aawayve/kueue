# KEP-9734: Historical Borrowing Fair Sharing

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [User Stories](#user-stories)
    - [Story 1: A week-long burst leaves no priority for a peer that stayed idle](#story-1-a-week-long-burst-leaves-no-priority-for-a-peer-that-stayed-idle)
    - [Story 2: A long-running borrower and a new borrower tie when they borrow the same amount](#story-2-a-long-running-borrower-and-a-new-borrower-tie-when-they-borrow-the-same-amount)
    - [Story 3: A sub-cohort that drains its queues loses its borrowing memory](#story-3-a-sub-cohort-that-drains-its-queues-loses-its-borrowing-memory)
  - [Notes](#notes)
  - [Risks and Mitigations](#risks-and-mitigations)
    - [A long half-life delays recovery after a burst](#a-long-half-life-delays-recovery-after-a-burst)
    - [Short sampling intervals increase API server write load](#short-sampling-intervals-increase-api-server-write-load)
    - [Re-enabling after a long outage reuses saved status unless cleared](#re-enabling-after-a-long-outage-reuses-saved-status-unless-cleared)
- [Design Details](#design-details)
  - [API](#api)
    - [Configuration API](#configuration-api)
    - [ClusterQueue and Cohort Status API](#clusterqueue-and-cohort-status-api)
  - [Validation](#validation)
  - [Handling](#handling)
    - [Periodic sampling and exponential decay](#periodic-sampling-and-exponential-decay)
    - [Effective borrowing and DRS calculation](#effective-borrowing-and-drs-calculation)
    - [State persistence and leader election](#state-persistence-and-leader-election)
  - [Feature interactions](#feature-interactions)
  - [Test Plan](#test-plan)
    - [Prerequisite testing updates](#prerequisite-testing-updates)
    - [Unit tests](#unit-tests)
    - [Integration tests](#integration-tests)
    - [e2e tests](#e2e-tests)
  - [Graduation Criteria](#graduation-criteria)
    - [Alpha](#alpha)
    - [Beta](#beta)
- [Implementation History](#implementation-history)
- [Drawbacks](#drawbacks)
- [Alternatives](#alternatives)
<!-- /toc -->

## Summary

This KEP adds a `HistoricalBorrowing` strategy to cohort-level Fair Sharing so
that Dominant Resource Share (DRS) ordering and preemption account for a
half-life decayed average of past borrowing alongside current borrowing, across
both `ClusterQueue`s and `Cohort`s.

## Motivation

Currently, cohort-level Fair Sharing ([KEP-1714](../1714-fair-sharing/README.md))
computes each `ClusterQueue` or `Cohort` share from instantaneous borrowing only.
The moment a `ClusterQueue` finishes a week-long burst that consumed 80% of a
shared `Cohort`, its DRS drops to `0`, making it indistinguishable from a peer
`ClusterQueue` that has been idle for months.

When two `ClusterQueue`s later contend for shared capacity:

- A tenant that just finished a large burst immediately regains full admission
  and preemption priority over a tenant that has not borrowed at all.
- Two tenants currently borrowing the same amount have the same share even if
  one has been borrowing for days and the other started a minute ago.
- Admission Fair Sharing (KEP-4136) decays historical usage only across
  `LocalQueue`s inside a single `ClusterQueue`, not across `ClusterQueue`s or
  `Cohort`s.

### Goals

- Penalize recent heavy borrowing when ordering admissions and selecting
  preemption targets across `ClusterQueue`s and `Cohort`s.
- Allow previously idle or light-borrowing queues to borrow more shared
  capacity than recent heavy borrowers while catching up, without losing
  nominal-quota protection or causing preemption ping-pong.
- Persist decayed borrowing in `ClusterQueue` and `Cohort` status so history
  survives `kueue-controller-manager` restarts and leader failovers.

### Non-Goals

- Replace instantaneous DRS (`Borrowing` remains the default strategy).
- Change how Admission Fair Sharing works across `LocalQueue`s inside a single
  `ClusterQueue`.
- Provide billing-grade usage accounting or store full time-series history.

## Proposal

Add a `strategy` field (`Borrowing` or `HistoricalBorrowing`) and a
`historicalBorrowing` configuration block under `fairSharing` in the Kueue
`Configuration`.

When `HistoricalBorrowing` is selected, `kueue-controller-manager` periodically
samples each `ClusterQueue` and `Cohort`'s current borrowing above its quota,
folds it into an exponentially decayed moving average (EMA) with a configurable
half-life, persists the EMA in `status.fairSharing.historicalBorrowingStatus`,
and computes each node's DRS from `currentBorrowing + k * decayedBorrowing`.

### User Stories

#### Story 1: A week-long burst leaves no priority for a peer that stayed idle

Team A borrows all idle GPUs in a shared `Cohort` for a week and then finishes
its batch. Team A and Team B then both submit new borrowing jobs at the same
time. Currently, both teams have `DRS = 0` when the burst ends, so Team A's new
workloads compete on equal footing with Team B's.

With `HistoricalBorrowing`, Team A retains a decayed borrowing penalty after
its burst ends, so Team B's pending workloads are admitted first:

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

#### Story 2: A long-running borrower and a new borrower tie when they borrow the same amount

Team A and Team B have equal nominal quotas and equal weights in the same
`Cohort`. Team A has been borrowing 16 GPUs for 24 hours; Team B has just
started borrowing 16 GPUs. When all `Cohort` capacity is full and Team B needs
8 more GPUs, current Fair Sharing sees both teams at equal current borrowing
and refuses to let Team B preempt Team A.

With `HistoricalBorrowing`, Team A's effective borrowing includes its decayed
history (`16 + 1 * decayedBorrowing`), raising Team A's DRS above Team B's
post-admission DRS so Team B can preempt 8 GPUs from Team A and catch up:

```yaml
apiVersion: kueue.x-k8s.io/v1beta2
kind: ClusterQueue
metadata:
  name: team-a
spec:
  cohortName: shared-gpus
  fairSharing:
    weight: 1
```

#### Story 3: A sub-cohort that drains its queues loses its borrowing memory

An organization groups `ClusterQueue`s under department `Cohort`s (`dept-a` and
`dept-b`) inside a root `Cohort`. `dept-a` borrows heavily from `dept-b`
through one of its `ClusterQueue`s and then drains that queue before submitting
work to a sibling `ClusterQueue` in `dept-a`.

Because `kueue-controller-manager` tracks and persists decayed borrowing on
each `Cohort` as well as each `ClusterQueue`, `dept-a` keeps its historical
borrowing score when compared against `dept-b`:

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

### Notes

- If a `ClusterQueue` or `Cohort` is deleted and recreated with the same name
  within one sampling interval before the delete event is processed, the
  recreated object can inherit the previous in-memory history, which then
  decays normally.

### Risks and Mitigations

#### A long half-life delays recovery after a burst

If an administrator configures `borrowingHalfLifeTime` much longer than the
workload burst cycle, a `ClusterQueue` that burst into idle capacity will keep
an elevated DRS for several half-lives even after returning within its nominal
quota.

Mitigation: History never marks a `ClusterQueue` as borrowing when its current
usage is at or below nominal quota, so workloads that fit within the queue's
own nominal quota keep their priority. Administrators can also lower
`borrowingHistoryWeight` (for example to `0.5`) or shorten
`borrowingHalfLifeTime`.

#### Short sampling intervals increase API server write load

Each sampling tick patches `status.fairSharing.historicalBorrowingStatus` on
every `ClusterQueue` and `Cohort` whose historical borrowing is non-zero, and
wakes the scheduler to retry inadmissible workloads in affected cohorts.

Mitigation: `borrowingSamplingInterval` defaults to `5m` and is validated to be
at least `1s`. Nodes that are not borrowing and have no residual history are
skipped without an API write.

#### Re-enabling after a long outage reuses saved status unless cleared

After a restart, failover, or a period with `HistoricalBorrowing` disabled, the
first sample decays the saved `borrowedResources` across the elapsed time since
`lastUpdate` and credits current borrowing over that same span. This is
accurate across restarts and failovers where workloads kept running, but can
over-credit a burst that started just before the strategy was re-enabled after
days off.

Mitigation: Document that administrators re-enabling `HistoricalBorrowing`
after a long period off can clear `status.fairSharing.historicalBorrowingStatus`
to start fresh.

## Design Details

### API

#### Configuration API

Add `Strategy` and `HistoricalBorrowing` to `FairSharing` in the
`config.kueue.x-k8s.io/v1beta2` Configuration API:

```go
type FairSharing struct {
	// preemptionStrategies indicates which constraints should be satisfied in
	// preemption.
	PreemptionStrategies []PreemptionStrategy `json:"preemptionStrategies"`

	// strategy selects what data feeds the dominant resource share (DRS) score
	// used for cohort-level ordering and preemption.
	// Possible values are:
	// - Borrowing: the DRS score reflects only instantaneous borrowing, i.e. the
	//   amount a ClusterQueue or Cohort currently uses above its nominal quota.
	//   This is the default.
	// - HistoricalBorrowing: the DRS score reflects a half-life decayed average of
	//   past borrowing, so a ClusterQueue that borrowed recently keeps paying a
	//   share penalty for a while after it stops. LessThanInitialShare must also
	//   pass on current borrowing alone, so history never breaks a tie.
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
type DRSStrategy string

const (
	DRSStrategyBorrowing           DRSStrategy = "Borrowing"
	DRSStrategyHistoricalBorrowing DRSStrategy = "HistoricalBorrowing"
)

type HistoricalBorrowingConfig struct {
	// borrowingHalfLifeTime is the time after which a past borrowing sample
	// contributes half as much to the decayed borrowing average. Larger values
	// make the share penalty fade more slowly after borrowing stops.
	// Saved history is reused when the strategy is enabled again; clear
	// status.fairSharing.historicalBorrowingStatus to start fresh.
	// Must be greater than zero. Required when strategy is HistoricalBorrowing.
	BorrowingHalfLifeTime metav1.Duration `json:"borrowingHalfLifeTime"`

	// borrowingSamplingInterval is how often the controller samples current
	// borrowing and folds it into the decayed borrowing average. Each sample
	// writes the status of every ClusterQueue and Cohort with remembered
	// borrowing, so short intervals increase API server load. Each status write
	// also retries the inadmissible workloads in its cohort tree.
	// Defaults to 5min. Must be at least 1s.
	BorrowingSamplingInterval metav1.Duration `json:"borrowingSamplingInterval"`

	// borrowingHistoryWeight (k) controls how strongly past borrowing influences
	// the dominant resource share (DRS) relative to current borrowing:
	// `effectiveBorrowing = currentBorrowing + k * decayedBorrowing`.
	// When an idle ClusterQueue (decayed borrowing 0) contends with an
	// equal-weight ClusterQueue whose decayed borrowing is `H`, the idle queue
	// can borrow `k * H` more before their DRS scores equalize.
	// Sample values:
	// - `0`: disables the historical penalty (equivalent to the `Borrowing` strategy).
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

Add `HistoricalBorrowingStatus` to `FairSharingStatus` in `kueue.x-k8s.io/v1beta2`
(shared by `ClusterQueue.status.fairSharing` and `Cohort.status.fairSharing`):

```go
type FairSharingStatus struct {
	// weightedShare represents the maximum of the ratios of usage
	// above nominal quota to the lendable resources in the
	// Cohort, among all the resources provided by the Node, and
	// divided by the weight.  If zero, it means that the usage of
	// the Node is below the nominal quota.  If the Node has a
	// weight of zero and is borrowing, this will return
	// 9223372036854775807, the maximum possible share value.
	// +required
	WeightedShare int64 `json:"weightedShare"`

	// historicalBorrowingStatus holds the decayed borrowing average used by the
	// HistoricalBorrowing fair sharing strategy. It is managed by Kueue and only
	// populated when the HistoricalBorrowingFairSharing feature gate is enabled and
	// fairSharing.strategy is HistoricalBorrowing. It is persisted so the decayed
	// average survives controller restarts and should not be edited by clients.
	// +optional
	HistoricalBorrowingStatus *HistoricalBorrowingStatus `json:"historicalBorrowingStatus,omitempty"`
}

// HistoricalBorrowingStatus holds the persisted, half-life decayed borrowing
// average per resource name.
type HistoricalBorrowingStatus struct {
	// borrowedResources is the half-life decayed borrowing average per resource
	// name, summed across flavors.
	// +required
	BorrowedResources corev1.ResourceList `json:"borrowedResources"`

	// lastUpdate is the time at which borrowedResources was last sampled.
	// +required
	LastUpdate metav1.Time `json:"lastUpdate"`
}
```

### Validation

Configuration defaulting runs before validation:

- When `fairSharing.historicalBorrowing` is non-nil:
  - `borrowingSamplingInterval` defaults to `5m` if zero.
  - `borrowingHistoryWeight` defaults to `"1"` if nil.

Configuration validation rejects:

- `fairSharing.strategy` values other than `""`, `Borrowing`, or
  `HistoricalBorrowing`.
- `fairSharing.strategy: HistoricalBorrowing` when the
  `HistoricalBorrowingFairSharing` feature gate is disabled.
- `fairSharing.strategy: HistoricalBorrowing` when
  `fairSharing.historicalBorrowing` is nil.
- `fairSharing.historicalBorrowing` set when `fairSharing.strategy` is `""` or
  `Borrowing`.
- `borrowingHalfLifeTime <= 0`.
- `borrowingSamplingInterval < 1s`.
- `borrowingHistoryWeight < 0`, `borrowingHistoryWeight > 10`, or a non-finite
  float conversion.

### Handling

#### Periodic sampling and exponential decay

For each `ClusterQueue` and `Cohort` node in the scheduler cache, instantaneous
borrowing for resource `r` is summed across flavors where usage exceeds the
node's subtree quota:

```
currentBorrowing(r) = sum over flavors f of r of max(0, usage(f) - subtreeQuota(f))
```

On every `borrowingSamplingInterval` (`elapsed >= borrowingSamplingInterval`
measured on a whole-second clock), `kueue-controller-manager` updates each
node's in-memory decayed borrowing average `decayedBorrowing(r)`:

```
alpha               = 1 - 0.5^(elapsed / borrowingHalfLifeTime)
decayedBorrowing(r) = (1 - alpha) * previousDecayedBorrowing(r) + alpha * currentBorrowing(r)
```

`decayedBorrowing(r)` is kept in floating-point accounting units (milliCPU for
`cpu`, whole units for other resources such as GPUs) so sub-unit per-tick
increments are not truncated to zero when `borrowingHalfLifeTime` is much
larger than `borrowingSamplingInterval`. When `currentBorrowing(r) == 0` and
`decayedBorrowing(r)` falls below `0.001` accounting units, the resource entry
is dropped; when all entries are dropped, `historicalBorrowingStatus` is
cleared to `nil`.

When persisted to `borrowedResources`, each entry is formatted as a decimal
`resource.Quantity` rounded down to 9 decimal places in the resource's standard
API unit.

#### Effective borrowing and DRS calculation

When `fairSharing.strategy` is `HistoricalBorrowing`, the DRS ratio for a node
with positive fair-sharing weight combines instantaneous borrowing with weighted
historical borrowing:

```
effectiveBorrowing(r) = currentBorrowing(r) + k * decayedBorrowing(r)
ratio(r)              = effectiveBorrowing(r) * 1000 / lendable(r)
weightedShare         = max over r of (ratio(r) / fairWeight)
```

where `k` is `borrowingHistoryWeight` (default `1`). Ties across resources with
equal `ratio(r)` are broken lexicographically by resource name, matching
`Borrowing`.

Because `currentBorrowing(r)` contributes with full weight `1` immediately,
admitting a borrowing workload raises the node's (and its ancestor `Cohort`s')
DRS in the scheduler snapshot right away without a separate entry-penalty
ledger, and simulated victim removal during preemption immediately lowers the
target's DRS.

`status.fairSharing.weightedShare` on both `ClusterQueue` and `Cohort` reports
the resulting history-adjusted `weightedShare`.

#### State persistence and leader election

- When a `ClusterQueue` or `Cohort` is added to the scheduler cache, or when an
  API update carries a `historicalBorrowingStatus.lastUpdate` newer than the
  node's in-memory sample timestamp, `kueue-controller-manager` loads
  `borrowedResources` and `lastUpdate` into memory. When no persisted status
  exists, the node starts with empty history and its sample clock set to `now`.
- Non-leader replicas watch `ClusterQueue` and `Cohort` status updates and load
  newer `historicalBorrowingStatus` values into their in-memory cache so
  history is already warm if leadership changes, without writing status.
- Only the leader replica samples the EMA and patches
  `status.fairSharing.historicalBorrowingStatus`. Sampling is timed from the
  in-memory sample clock rather than the persisted status, so a failed or
  conflicted status patch never double-applies decay on the next reconcile.
- Whenever a `ClusterQueue` or `Cohort`'s `historicalBorrowingStatus` changes,
  `kueue-controller-manager` notifies the queue manager so inadmissible
  workloads in that cohort tree are retried for scheduling and preemption.
- When a `Cohort` is deleted, its in-memory historical borrowing is cleared even
  if the `Cohort` remains in the hierarchy as an implicit parent of child
  queues.
- When `HistoricalBorrowingFairSharing` is disabled or `fairSharing.strategy`
  is `Borrowing`, the sampling reconcilers are not registered and persisted
  `historicalBorrowingStatus` fields are ignored.

### Feature interactions

- **`FairSharingPrioritizeNonBorrowing`:** Decayed history only raises the DRS
  ratio and never marks a node as actively borrowing. Whether a `ClusterQueue`
  or `Cohort` counts as borrowing depends on `currentBorrowing` alone, so
  workloads that fit within a queue's nominal quota retain their non-borrowing
  priority and cannot be preempted by fair sharing.
- **Zero fair-sharing weight (`fairSharing.weight: 0`):** A node with weight
  `0` receives an infinite share only when it is currently borrowing; leftover
  historical borrowing alone does not give a weight-`0` node an infinite share.
- **Fair-sharing preemption (`LessThanOrEqualToFinalShare` and
  `LessThanInitialShare`):**
  - `LessThanOrEqualToFinalShare` (S2-a) compares the preemptor's
    post-admission history-adjusted share against the target's post-removal
    history-adjusted share.
  - `LessThanInitialShare` (S2-b) requires the preemptor's post-admission share
    to be strictly less than the target's pre-removal share both **with**
    history and **without** history (on current borrowing alone). Requiring
    strict inequality on current borrowing prevents a history-only gap from
    breaking a tie between two queues at equal current borrowing and causing
    preemption ping-pong on every sampling tick.
- **Hierarchical `Cohort`s ([KEP-79](../79-hierarchical-cohorts/README.md)):**
  Both `ClusterQueue` and `Cohort` nodes maintain and persist their own
  `historicalBorrowingStatus`. Admission ordering and almost-LCA preemption
  comparisons evaluate each node's history-adjusted DRS at its level in the
  cohort hierarchy.
- **Admission Fair Sharing (KEP-4136):** Independent and compatible. Admission
  Fair Sharing orders workload candidates across `LocalQueue`s inside a single
  `ClusterQueue` using decayed total usage, while `HistoricalBorrowing` orders
  and preempts across `ClusterQueue`s and `Cohort`s using decayed borrowing
  above quota.
- **Dynamic Quota Orchestration ([KEP-12382](../12382-dynamic-quota-orchestration/README.md))
  and quota updates:** Changes to nominal or effective quota update
  `currentBorrowing` from the next sample onward without rescaling previously
  accumulated `borrowedResources`.

### Test Plan

- [x] I/we understand the owners of the involved components may require updates
  to existing tests to make this code solid enough prior to committing the
  changes necessary to implement this enhancement.

#### Prerequisite testing updates

Extend the fair-sharing integration test setup to accept a custom `FairSharing`
configuration so tests can configure `strategy: HistoricalBorrowing`,
`borrowingHalfLifeTime`, `borrowingSamplingInterval`, and
`borrowingHistoryWeight`.

#### Unit tests

- **Configuration defaulting and validation:**
  - Defaulting of `borrowingSamplingInterval` (`5m`) and
    `borrowingHistoryWeight` (`"1"`).
  - Rejection of `HistoricalBorrowing` when `HistoricalBorrowingFairSharing` is
    disabled or `historicalBorrowing` is nil; rejection of
    `historicalBorrowing` when `strategy` is `Borrowing`; validation of
    `borrowingHalfLifeTime > 0`, `borrowingSamplingInterval >= 1s`, and
    `borrowingHistoryWeight` in `[0, 10]`.
- **Scheduler cache and DRS math:**
  - EMA blending, multi-step half-life decay, sub-unit GPU precision, and
    epsilon cleanup to `nil`.
  - Decimal `Quantity` round-trip persistence and restoration.
  - Additive DRS (`currentBorrowing + k * decayedBorrowing`) catch-up margins
    across `k = 0`, `0.5`, `1`, and `2`, hierarchical `Cohort` DRS, weight-`0`
    nodes with history, and current-borrowing comparison for
    `LessThanInitialShare`.
  - Newer-status-wins cache loading on add, follower sync, and clearing history
    when a `Cohort` is deleted.
- **Controller reconciliation:**
  - Periodic sampling and status patching on the leader replica, no-op status
    writes on follower replicas, predicate filtering of non-history updates,
    conflict resilience without double decay, and event-burst deduplication
    within a single sampling interval.
  - Queue manager notification when `ClusterQueue` or `Cohort`
    `historicalBorrowingStatus` changes.

#### Integration tests

Add fair-sharing scheduler integration tests covering:

- Admission ordering across `ClusterQueue`s and across `Cohort`s after a
  previous borrower's burst, including preservation of nominal-quota priority
  for the past borrower.
- Catch-up borrowing under `borrowingHistoryWeight` (`k = 1`, `k = 2`, and
  `k = 0` matching `Borrowing`).
- Preemption victim selection between `ClusterQueue`s and between `Cohort`s
  when current borrowing is tied and only historical borrowing differs,
  including retrying a parked inadmissible workload on the next sampling tick.
- Prevention of preemption ping-pong under `LessThanInitialShare` when two
  queues have equal current borrowing and only history differs.
- Weight-`0` `ClusterQueue` with historical borrowing not preempted within its
  nominal quota.
- Decay of `historicalBorrowingStatus` to `nil` when borrowing stops, and
  restoration of persisted `historicalBorrowingStatus` across a cache/scheduler
  restart.

#### e2e tests

No new e2e tests are required for Alpha because historical borrowing depends
only on control-plane scheduling, cache state, and status reconciliation
already exercised against a real `kube-apiserver` and `etcd` in the single-cluster
integration suite.

### Graduation Criteria

#### Alpha

- Feature gate `HistoricalBorrowingFairSharing` disabled by default.
- `FairSharing.Strategy`, `FairSharing.HistoricalBorrowing`, and
  `FairSharingStatus.HistoricalBorrowingStatus` implemented with defaulting and
  validation.
- Periodic EMA sampling, status persistence, and history-adjusted DRS for
  `ClusterQueue`s and `Cohort`s.
- Unit and integration tests passing in CI.

#### Beta

- `HistoricalBorrowingFairSharing` enabled by default.
- Positive feedback from users and all reported bugs fixed.
- User documentation and configuration examples published on the Kueue website.
- Re-evaluate with user feedback whether an adaptive preemption projection
  horizon or workload minimum runtime integration is needed under sustained
  contention (see [Alternatives](#alternatives)).

## Implementation History

- 2026-03-05: Initial KEP draft.
- 2026-11-09: Updated design to use `currentBorrowing + k * decayedBorrowing`,
  score-only history, and `LessThanInitialShare` current-share tie protection.

## Drawbacks

- Adds a second DRS strategy and three configuration parameters under
  `fairSharing.historicalBorrowing` for administrators to understand.
- Periodic status writes add API server traffic proportional to the number of
  `ClusterQueue`s and `Cohort`s with active or decaying borrowing history.

## Alternatives

1. **Replace current borrowing with pure EMA plus an admission entry penalty.**
   An earlier draft replaced `currentBorrowing` with `decayedBorrowing` and
   added an entry penalty (`alpha * deltaBorrowing`) on admission. With a `5m`
   sampling interval and `24h` half-life (`alpha ≈ 0.0024`), new borrowing was
   scaled down by ~400x until the next sampling tick, allowing a queue to
   admit large bursts before its score moved. It also prevented simulated
   victim removal from lowering `TargetNewShare` during preemption (`S2-a`
   collapsed into `S2-b`) and required a separate entry-penalty ledger across
   the cohort hierarchy. Using `currentBorrowing + k * decayedBorrowing` avoids
   all three issues.
2. **Use `max(currentBorrowing, decayedBorrowing)`.** A `max` fold only raises
   a queue's score when its current borrowing is below its decayed average.
   Once a heavy past borrower resumes borrowing at its previous level, `max`
   gives it the exact same score as a brand-new borrower at that level, so the
   new borrower cannot catch up.
3. **Predictive preemption projection (`preemptionProjectionHorizon`) and a
   hard dependency on `minAdmitDuration` (KEP-9876).** Needed under the pure-EMA
   model because `S2-a` collapsed into `S2-b` and caused two contending queues
   to preempt each other every two sampling intervals. With
   `currentBorrowing + k * decayedBorrowing` and the current-share guard on
   `LessThanInitialShare`, history alone never triggers `S2-b` preemption
   between equal current borrowers. Can be revisited for Beta if user feedback
   shows a need for horizon-based damping.
4. **Decay only at `ClusterQueue` leaves and sum up the tree on read.** Avoids
   per-`Cohort` status persistence, but a sub-`Cohort` that drains one child
   `ClusterQueue` and shifts bursts to a sibling `ClusterQueue` would lose its
   cohort-level history if the first queue is deleted or reconfigured.
5. **Extend Admission Fair Sharing (KEP-4136) to cohorts.** Admission Fair
   Sharing decays total usage rather than borrowing above quota and only orders
   admissions, leaving cohort-level preemption targeting unaware of history.
