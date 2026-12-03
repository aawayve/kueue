/*
Copyright The Kubernetes Authors.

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

package scheduler

import (
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/clock"

	config "sigs.k8s.io/kueue/apis/config/v1beta2"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/cache/hierarchy"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/metrics"
)

const defaultBorrowingHistoryWeight = 1.0

// historicalBorrowingState holds all cache-level data for the HistoricalBorrowing
// DRS strategy so shared cache.go needs only a single field.
type historicalBorrowingState struct {
	cfg        *config.HistoricalBorrowingConfig
	clock      clock.Clock
	lastSample map[string]time.Time
}

func withHistoricalBorrowing(cfg *config.HistoricalBorrowingConfig) Option {
	return func(c *Cache) {
		c.hb.cfg = cfg
		if c.hb.clock == nil {
			c.hb.clock = clock.RealClock{}
		}
	}
}

// HistoricalBorrowingOption returns a cache Option that enables historical
// borrowing when fairSharing selects the HistoricalBorrowing strategy and
// provides its config; otherwise it is a no-op.
func HistoricalBorrowingOption(fs *config.FairSharing) Option {
	if fs == nil || fs.Strategy != config.DRSStrategyHistoricalBorrowing || fs.HistoricalBorrowing == nil {
		return func(*Cache) {}
	}
	return withHistoricalBorrowing(fs.HistoricalBorrowing)
}

// HistoricalBorrowingActive reports whether the historical borrowing DRS
// strategy is in use for this cache.
func (c *Cache) HistoricalBorrowingActive() bool {
	return features.Enabled(features.HistoricalBorrowingFairSharing) && c.hb.cfg != nil
}

func historicalSeededKey(kind, name string) string {
	return kind + ":" + name
}

func (c *Cache) borrowingHistoryWeight() float64 {
	if c.hb.cfg == nil {
		return 0
	}
	if c.hb.cfg.BorrowingHistoryWeight != nil {
		return c.hb.cfg.BorrowingHistoryWeight.AsApproximateFloat64()
	}
	return defaultBorrowingHistoryWeight
}

func ensureHistoricalBorrowingMap(rn *resourceNode) {
	if rn.HistoricalBorrowing == nil {
		rn.HistoricalBorrowing = make(map[corev1.ResourceName]float64)
	}
}

func (c *Cache) ensureHistoricalBorrowingNodeLocked(rn *resourceNode) {
	ensureHistoricalBorrowingMap(rn)
	rn.BorrowingHistoryWeight = c.borrowingHistoryWeight()
}

func (c *Cache) initHistoricalBorrowingLastSampleLocked() {
	if c.hb.lastSample == nil {
		c.hb.lastSample = make(map[string]time.Time)
	}
}

// loadIfNewerLocked replaces the node's in-memory history with status when the
// node has not been loaded yet, or when status is newer than the last in-memory
// sample. It reports whether in-memory history was loaded or replaced.
func (c *Cache) loadIfNewerLocked(key string, rn *resourceNode, status *kueue.HistoricalBorrowingStatus, now time.Time) bool {
	c.initHistoricalBorrowingLastSampleLocked()
	last, loaded := c.hb.lastSample[key]
	if loaded && (status == nil || !status.LastUpdate.After(last)) {
		return false
	}
	clear(rn.HistoricalBorrowing)
	seedHistoricalBorrowingNode(rn, status)
	c.hb.lastSample[key] = now
	if status != nil && !status.LastUpdate.IsZero() {
		c.hb.lastSample[key] = status.LastUpdate.Time
	}
	return true
}

func (c *Cache) loadHistoricalBorrowingLocked(key string, rn *resourceNode, fs *kueue.FairSharingStatus) bool {
	if !c.HistoricalBorrowingActive() {
		return false
	}
	var status *kueue.HistoricalBorrowingStatus
	if fs != nil {
		status = fs.HistoricalBorrowingStatus
	}
	c.ensureHistoricalBorrowingNodeLocked(rn)
	return c.loadIfNewerLocked(key, rn, status, c.hb.clock.Now().Truncate(time.Second))
}

func (c *Cache) loadClusterQueueHistoricalBorrowingLocked(cq *clusterQueue, fs *kueue.FairSharingStatus) {
	if c.loadHistoricalBorrowingLocked(historicalSeededKey("cq", string(cq.Name)), &cq.resourceNode, fs) {
		c.refreshClusterQueueHistoricalBorrowingMetricsLocked(cq)
	}
}

func (c *Cache) loadCohortHistoricalBorrowingLocked(cohort *cohort, fs *kueue.FairSharingStatus) {
	if c.loadHistoricalBorrowingLocked(historicalSeededKey("cohort", string(cohort.Name)), &cohort.resourceNode, fs) {
		c.refreshCohortHistoricalBorrowingMetricsLocked(cohort)
	}
}

func (c *Cache) refreshClusterQueueHistoricalBorrowingMetricsLocked(cq *clusterQueue) {
	if !c.HistoricalBorrowingActive() || !c.resourceMetricsEnabled {
		return
	}
	metrics.ClearClusterQueueHistoricalBorrowing(cq.Name)
	c.reportClusterQueueHistoricalBorrowingMetricsLocked(cq)
}

func (c *Cache) reportClusterQueueHistoricalBorrowingMetricsLocked(cq *clusterQueue) {
	if !c.HistoricalBorrowingActive() || len(cq.resourceNode.HistoricalBorrowing) == 0 {
		return
	}
	clVals := cq.GetCustomLabelValues()
	for r, v := range cq.resourceNode.HistoricalBorrowing {
		metrics.ReportClusterQueueHistoricalBorrowing(cq.Name, r, historicalBorrowingAPIUnits(r, v), clVals, c.roleTracker)
	}
}

func (c *Cache) refreshCohortHistoricalBorrowingMetricsLocked(cohort *cohort) {
	if !c.HistoricalBorrowingActive() {
		return
	}
	metrics.ClearCohortHistoricalBorrowing(cohort.Name)
	c.reportCohortHistoricalBorrowingMetricsLocked(cohort)
}

func (c *Cache) reportCohortHistoricalBorrowingMetricsLocked(cohort *cohort) {
	if !c.HistoricalBorrowingActive() || len(cohort.resourceNode.HistoricalBorrowing) == 0 {
		return
	}
	clVals := c.customLabels.CohortGet(cohort.Name)
	for r, v := range cohort.resourceNode.HistoricalBorrowing {
		metrics.ReportCohortHistoricalBorrowing(cohort.Name, r, historicalBorrowingAPIUnits(r, v), clVals, c.roleTracker)
	}
}

func (c *Cache) forgetClusterQueueHistoricalBorrowingLocked(name kueue.ClusterQueueReference) {
	key := historicalSeededKey("cq", string(name))
	if _, ok := c.hb.lastSample[key]; ok {
		delete(c.hb.lastSample, key)
		metrics.ClearClusterQueueHistoricalBorrowing(name)
	}
}

func (c *Cache) forgetCohortHistoricalBorrowingLocked(name kueue.CohortReference) {
	key := historicalSeededKey("cohort", string(name))
	if _, ok := c.hb.lastSample[key]; ok {
		delete(c.hb.lastSample, key)
		metrics.ClearCohortHistoricalBorrowing(name)
	}
}

func (c *Cache) syncHistoricalBorrowing(
	key string,
	lookup func() (rn *resourceNode, canBorrow bool, report func()),
	status *kueue.HistoricalBorrowingStatus,
	now time.Time,
	leader bool,
) (newStatus *kueue.HistoricalBorrowingStatus, requeueAfter time.Duration, sampled bool) {
	if !c.HistoricalBorrowingActive() {
		return nil, 0, false
	}
	c.Lock()
	defer c.Unlock()
	interval := c.hb.cfg.BorrowingSamplingInterval.Duration
	rn, canBorrow, report := lookup()
	if rn == nil {
		return nil, interval, false
	}
	c.ensureHistoricalBorrowingNodeLocked(rn)
	loadedNewer := c.loadIfNewerLocked(key, rn, status, now)
	if !leader {
		if status == nil && len(rn.HistoricalBorrowing) > 0 {
			clear(rn.HistoricalBorrowing)
			if now.After(c.hb.lastSample[key]) {
				c.hb.lastSample[key] = now
			}
			loadedNewer = true
		}
		if loadedNewer {
			report()
		}
		return nil, interval, false
	}
	elapsed := max(0, now.Sub(c.hb.lastSample[key]))
	if elapsed < interval {
		if loadedNewer {
			report()
		}
		return nil, interval - elapsed, false
	}
	sampleHistoricalBorrowing(rn, canBorrow, elapsed, c.hb.cfg.BorrowingHalfLifeTime.Duration)
	c.hb.lastSample[key] = now
	report()
	return historicalBorrowingStatus(rn, now), interval, true
}

func (c *Cache) SyncClusterQueueHistoricalBorrowing(
	name kueue.ClusterQueueReference,
	status *kueue.HistoricalBorrowingStatus,
	now time.Time,
	leader bool,
) (newStatus *kueue.HistoricalBorrowingStatus, requeueAfter time.Duration, sampled bool) {
	return c.syncHistoricalBorrowing(
		historicalSeededKey("cq", string(name)),
		func() (*resourceNode, bool, func()) {
			cq := c.hm.ClusterQueue(name)
			if cq == nil || (cq.HasParent() && hierarchy.HasCycle(cq.Parent())) {
				return nil, false, nil
			}
			return &cq.resourceNode, cq.HasParent(), func() { c.refreshClusterQueueHistoricalBorrowingMetricsLocked(cq) }
		},
		status,
		now,
		leader,
	)
}

func (c *Cache) SyncCohortHistoricalBorrowing(
	name kueue.CohortReference,
	status *kueue.HistoricalBorrowingStatus,
	now time.Time,
	leader bool,
) (newStatus *kueue.HistoricalBorrowingStatus, requeueAfter time.Duration, sampled bool) {
	return c.syncHistoricalBorrowing(
		historicalSeededKey("cohort", string(name)),
		func() (*resourceNode, bool, func()) {
			cohort := c.hm.Cohort(name)
			if cohort == nil || !cohort.IsExplicit() || hierarchy.HasCycle(cohort) {
				return nil, false, nil
			}
			return &cohort.resourceNode, cohort.HasParent(), func() { c.refreshCohortHistoricalBorrowingMetricsLocked(cohort) }
		},
		status,
		now,
		leader,
	)
}

func historicalBorrowingStatus(rn *resourceNode, now time.Time) *kueue.HistoricalBorrowingStatus {
	if len(rn.HistoricalBorrowing) == 0 {
		return nil
	}
	return &kueue.HistoricalBorrowingStatus{
		BorrowedResources: historicalBorrowingToResourceList(rn.HistoricalBorrowing),
		LastUpdate:        metav1.NewTime(now),
	}
}
