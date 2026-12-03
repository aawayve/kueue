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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	configapi "sigs.k8s.io/kueue/apis/config/v1beta2"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/resources"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	testingmetrics "sigs.k8s.io/kueue/pkg/util/testing/metrics"
)

func TestHistoricalBorrowingRaisesShareWithoutFlaggingBorrowing(t *testing.T) {
	cpuReq := resources.FlavorResourceQuantities{cpuFR: resources.NewAmount(1)}
	cases := map[string]func(t *testing.T) DRS{
		"single CQ idle after sampling": func(t *testing.T) DRS {
			cache := newHistoricalBorrowingCache(t)
			cqImpl := cache.hm.ClusterQueue("cq")
			addUsage(cqImpl, cpuFR, cpuCores(15))
			sampleCQAfter(cache, "cq", time.Minute)
			removeUsage(cqImpl, cpuFR, cpuCores(6))
			return dominantResourceShare(cqImpl, nil)
		},
		"remembered then idle sibling": func(t *testing.T) DRS {
			cache := newTwoCQCohortCache(t)
			return dominantResourceShare(rememberCPUBorrowing(cache, "cqA"), nil)
		},
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			drs := setup(t)
			if drs.IsZero() {
				t.Fatal("expected non-zero DRS from historical borrowing")
			}
			if drs.IsBorrowing() || drs.IsBorrowingOn(cpuReq) {
				t.Fatal("expected history alone not to flag the node as borrowing")
			}
		})
	}
}

func TestHistoricalBorrowingFlagsOnlyCurrentFlavors(t *testing.T) {
	f1FR := resources.FlavorResource{Flavor: "f1", Resource: corev1.ResourceCPU}
	f2FR := resources.FlavorResource{Flavor: "f2", Resource: corev1.ResourceCPU}

	cache := newTwoFlavorCache(t)
	cqImpl := cache.hm.ClusterQueue("cq")
	addUsage(cqImpl, f1FR, cpuCores(12))
	loadCQ(cache, "cq", cpuHistoryStatus(8000))

	drs := dominantResourceShare(cqImpl, nil)
	if !drs.IsBorrowingOn(resources.FlavorResourceQuantities{f1FR: cpuCores(1)}) {
		t.Fatal("expected node to borrow on f1")
	}
	if drs.IsBorrowingOn(resources.FlavorResourceQuantities{f2FR: cpuCores(1)}) {
		t.Fatal("expected no borrowing on f2 from history alone")
	}
}

func TestDRSWithoutHistory(t *testing.T) {
	t.Run("remembered then idle sibling", func(t *testing.T) {
		drs := dominantResourceShare(rememberCPUBorrowing(newTwoCQCohortCache(t), "cqA"), nil)
		if drs.IsZero() || !drs.WithoutHistory().IsZero() {
			t.Fatalf("expected non-zero DRS that is zero without history, got %+v", drs)
		}
	})
	t.Run("borrowing with history", func(t *testing.T) {
		cache := newCatchupCache(t, historicalBorrowingCfg(), 1, 1)
		cqA, cqB := cache.hm.ClusterQueue("cqA"), cache.hm.ClusterQueue("cqB")
		addUsage(cqA, cpuFR, cpuCores(1))
		addUsage(cqB, cpuFR, cpuCores(1))
		seedCPUHistory(&cqA.resourceNode, cpuCores(5))
		a, b := dominantResourceShare(cqA, nil), dominantResourceShare(cqB, nil)
		if CompareDRS(b, a) >= 0 {
			t.Fatalf("expected history to rank cqA above cqB: a=%+v b=%+v", a, b)
		}
		if got := CompareDRS(b.WithoutHistory(), a.WithoutHistory()); got != 0 {
			t.Fatalf("expected equal current borrowers to tie without history, CompareDRS=%d", got)
		}
		seedCPUHistoryK(&cqA.resourceNode, cpuCores(5), 0)
		if got := CompareDRS(a.WithoutHistory(), dominantResourceShare(cqA, nil)); got != 0 {
			t.Fatalf("expected WithoutHistory to match the k=0 share, CompareDRS=%d", got)
		}
	})
}

func TestHistoricalBorrowingLoadsOnAdd(t *testing.T) {
	cases := map[string]func(t *testing.T, c *Cache) resourceNode{
		"clusterqueue": func(t *testing.T, c *Cache) resourceNode {
			cq := singleFlavorCQ()
			cq.Name = "cq2"
			withHBStatus(&cq.Status.FairSharing, 5000, hbBaseTime.Add(time.Second))
			if err := c.AddClusterQueue(t.Context(), cq); err != nil {
				t.Fatalf("AddClusterQueue: %v", err)
			}
			return c.hm.ClusterQueue("cq2").getResourceNode()
		},
		"cohort": func(t *testing.T, c *Cache) resourceNode {
			cohort := singleFlavorCohort()
			cohort.Name = "cohort2"
			withHBStatus(&cohort.Status.FairSharing, 5000, hbBaseTime.Add(time.Second))
			if err := c.AddOrUpdateCohort(cohort); err != nil {
				t.Fatalf("AddOrUpdateCohort: %v", err)
			}
			return c.hm.Cohort("cohort2").getResourceNode()
		},
	}
	for name, add := range cases {
		t.Run(name, func(t *testing.T) {
			cache := newHistoricalBorrowingCache(t)
			if got := cpuHistory(add(t, cache)); got != 5000 {
				t.Fatalf("loaded historical borrowing = %v, want 5000", got)
			}
		})
	}
}

func TestHistoricalBorrowingNewerStatusWins(t *testing.T) {
	for name, tc := range map[string]struct {
		sync        func(c *Cache, status *kueue.HistoricalBorrowingStatus, at time.Time, leader bool)
		node        func(c *Cache) resourceNode
		metricCount func() int
	}{
		"clusterqueue": {
			sync: func(c *Cache, s *kueue.HistoricalBorrowingStatus, at time.Time, leader bool) {
				c.SyncClusterQueueHistoricalBorrowing("cq", s, at, leader)
			},
			node: func(c *Cache) resourceNode { return c.hm.ClusterQueue("cq").getResourceNode() },
			metricCount: func() int {
				return len(testingmetrics.CollectFilteredGaugeVec(metrics.ClusterQueueHistoricalBorrowing, map[string]string{"cluster_queue": "cq"}))
			},
		},
		"cohort": {
			sync: func(c *Cache, s *kueue.HistoricalBorrowingStatus, at time.Time, leader bool) {
				c.SyncCohortHistoricalBorrowing("cohort", s, at, leader)
			},
			node: func(c *Cache) resourceNode { return c.hm.Cohort("cohort").getResourceNode() },
			metricCount: func() int {
				return len(testingmetrics.CollectFilteredGaugeVec(metrics.CohortHistoricalBorrowing, map[string]string{"cohort": "cohort"}))
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Cleanup(func() { metrics.InitMetricVectors(nil) })
			cache := newHistoricalBorrowingCache(t)
			cache.resourceMetricsEnabled = true

			first := cpuHistoryStatus(5000)
			tc.sync(cache, first, first.LastUpdate.Time, false)
			if got := cpuHistory(tc.node(cache)); got != 5000 || tc.metricCount() != 1 {
				t.Fatalf("after first load = (%v, metrics=%d), want (5000, 1)", got, tc.metricCount())
			}

			older := cpuHistoryStatus(9000)
			older.LastUpdate = metav1.NewTime(first.LastUpdate.Add(-time.Second))
			tc.sync(cache, older, first.LastUpdate.Time, false)
			// Leader preserves in-memory history across a lagging nil status.
			tc.sync(cache, nil, first.LastUpdate.Add(10*time.Second), true)
			if got := cpuHistory(tc.node(cache)); got != 5000 {
				t.Fatalf("older or nil-on-leader replaced memory: %v, want 5000", got)
			}

			// Follower clears memory and metrics when status clears to nil.
			tc.sync(cache, nil, first.LastUpdate.Add(time.Minute), false)
			if got := tc.node(cache).HistoricalBorrowing; len(got) != 0 || tc.metricCount() != 0 {
				t.Fatalf("nil status on follower = (%v, metrics=%d), want empty", got, tc.metricCount())
			}
		})
	}
}

func TestHistoricalBorrowingReloadsAfterRecreate(t *testing.T) {
	cache := newHistoricalBorrowingCache(t)
	loadCQ(cache, "cq", cpuHistoryStatus(5000))

	cache.DeleteClusterQueue(singleFlavorCQ())
	if _, loaded := cache.hb.lastSample[historicalSeededKey("cq", "cq")]; loaded {
		t.Fatal("expected sampling clock to be cleared on delete")
	}

	cq := singleFlavorCQ()
	withHBStatus(&cq.Status.FairSharing, 3000, hbBaseTime.Add(time.Second))
	if err := cache.AddClusterQueue(t.Context(), cq); err != nil {
		t.Fatalf("re-AddClusterQueue: %v", err)
	}
	if got := cpuHistory(cache.hm.ClusterQueue("cq").getResourceNode()); got != 3000 {
		t.Fatalf("reloaded historical borrowing = %v, want 3000", got)
	}
}

func TestHistoricalBorrowingDeleteCohortClearsImplicitNode(t *testing.T) {
	cache := newHistoricalBorrowingCache(t)
	loadCohort(cache, "cohort", cpuHistoryStatus(5000))

	cache.DeleteCohort("cohort")
	cohort := cache.hm.Cohort("cohort")
	if cohort == nil || len(cohort.getResourceNode().HistoricalBorrowing) != 0 {
		t.Fatalf("expected surviving implicit cohort with empty history, got %+v", cohort)
	}
	if err := cache.AddOrUpdateCohort(singleFlavorCohort()); err != nil {
		t.Fatalf("re-AddOrUpdateCohort: %v", err)
	}
	if got := cache.hm.Cohort("cohort").getResourceNode().HistoricalBorrowing; len(got) != 0 {
		t.Fatalf("expected recreated cohort without status to start empty, got %v", got)
	}
}

func TestHistoricalBorrowingRestoreRoundTrip(t *testing.T) {
	cache := newTwoFlavorCache(t)
	loadCQ(cache, "cq", cpuHistoryStatus(5000))

	persisted := historicalBorrowingStatus(&cache.hm.ClusterQueue("cq").resourceNode, hbBaseTime)
	if persisted == nil || persisted.BorrowedResources.Cpu().MilliValue() != 5000 {
		t.Fatalf("round-trip status = %v, want 5000m", persisted)
	}
}

func TestHistoricalBorrowingOption(t *testing.T) {
	cases := map[string]struct {
		gateEnabled bool
		fs          *configapi.FairSharing
		wantActive  bool
	}{
		"nil fairSharing":           {gateEnabled: true, fs: nil, wantActive: false},
		"borrowing strategy":        {gateEnabled: true, fs: &configapi.FairSharing{Strategy: configapi.DRSStrategyBorrowing}, wantActive: false},
		"historical without config": {gateEnabled: true, fs: &configapi.FairSharing{Strategy: configapi.DRSStrategyHistoricalBorrowing}, wantActive: false},
		"historical gate disabled": {
			gateEnabled: false,
			fs:          &configapi.FairSharing{Strategy: configapi.DRSStrategyHistoricalBorrowing, HistoricalBorrowing: historicalBorrowingCfg()},
			wantActive:  false,
		},
		"historical gate+config set": {
			gateEnabled: true,
			fs:          &configapi.FairSharing{Strategy: configapi.DRSStrategyHistoricalBorrowing, HistoricalBorrowing: historicalBorrowingCfg()},
			wantActive:  true,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			features.SetFeatureGateDuringTest(t, features.HistoricalBorrowingFairSharing, tc.gateEnabled)
			cache := New(utiltesting.NewFakeClient(), HistoricalBorrowingOption(tc.fs))
			if got := cache.HistoricalBorrowingActive(); got != tc.wantActive {
				t.Fatalf("HistoricalBorrowingActive() = %v, want %v", got, tc.wantActive)
			}
		})
	}
}

func TestHistoricalBorrowingSyncNoOp(t *testing.T) {
	cases := map[string]struct {
		gateEnabled bool
		cqName      kueue.ClusterQueueReference
		cohortName  kueue.CohortReference
	}{
		"inactive strategy": {gateEnabled: false, cqName: "cq", cohortName: "cohort"},
		"missing object":    {gateEnabled: true, cqName: "missing", cohortName: "missing"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			features.SetFeatureGateDuringTest(t, features.HistoricalBorrowingFairSharing, tc.gateEnabled)
			cache := New(utiltesting.NewFakeClient(), WithFairSharing(true), withHistoricalBorrowing(historicalBorrowingCfg()))
			_ = cache.AddOrUpdateCohort(singleFlavorCohort())
			_ = cache.AddClusterQueue(t.Context(), singleFlavorCQ())

			if status, _, sampled := cache.SyncClusterQueueHistoricalBorrowing(tc.cqName, cpuHistoryStatus(5000), hbBaseTime, true); status != nil || sampled {
				t.Fatalf("SyncClusterQueueHistoricalBorrowing = (%v, %v), want (nil, false)", status, sampled)
			}
			if status, _, sampled := cache.SyncCohortHistoricalBorrowing(tc.cohortName, cpuHistoryStatus(5000), hbBaseTime, true); status != nil || sampled {
				t.Fatalf("SyncCohortHistoricalBorrowing = (%v, %v), want (nil, false)", status, sampled)
			}
		})
	}
}
