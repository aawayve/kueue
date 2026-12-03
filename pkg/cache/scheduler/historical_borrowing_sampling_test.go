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
	"math"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	testingclock "k8s.io/utils/clock/testing"

	configapi "sigs.k8s.io/kueue/apis/config/v1beta2"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/resources"
	"sigs.k8s.io/kueue/pkg/util/roletracker"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	testingmetrics "sigs.k8s.io/kueue/pkg/util/testing/metrics"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
)

func TestHistoricalBorrowingSampleAndDecay(t *testing.T) {
	cases := map[string]struct {
		run           func(c *Cache, cq *clusterQueue)
		wantMilli     float64
		wantCleared   bool
		wantNilStatus bool
		wantZeroDRS   bool
	}{
		"zero half-life is a no-op": {
			run: func(_ *Cache, cq *clusterQueue) {
				addUsage(cq, cpuFR, cpuCores(15))
				sampleHistoricalBorrowing(&cq.resourceNode, true, time.Minute, 0)
			},
			wantCleared: true,
		},
		"seeding without status leaves EMA empty": {
			run: func(c *Cache, cq *clusterQueue) {
				addUsage(cq, cpuFR, cpuCores(15))
				loadCQ(c, "cq", nil)
			},
			wantCleared: true,
		},
		"half-life elapsed halves existing EMA": {
			run: func(c *Cache, cq *clusterQueue) {
				seedCPUHistory(&cq.resourceNode, cpuCores(8))
				sampleCQAfter(c, "cq", halfLife)
			},
			wantMilli: 4000,
		},
		"long idle window decays EMA to zero and clears status": {
			run: func(c *Cache, cq *clusterQueue) {
				addUsage(cq, cpuFR, cpuCores(15))
				sampleCQAfter(c, "cq", time.Minute)
				removeUsage(cq, cpuFR, cpuCores(15))
				sampleCQAfter(c, "cq", 30*halfLife)
			},
			wantCleared:   true,
			wantNilStatus: true,
			wantZeroDRS:   true,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cache := newHistoricalBorrowingCache(t)
			cqImpl := cache.hm.ClusterQueue("cq")
			tc.run(cache, cqImpl)

			if tc.wantCleared {
				if got := cqImpl.getResourceNode().HistoricalBorrowing; len(got) != 0 {
					t.Fatalf("expected empty HistoricalBorrowing, got %v", got)
				}
			} else if got := cpuHistory(cqImpl.getResourceNode()); got != tc.wantMilli {
				t.Fatalf("cpuHistory = %v, want %v", got, tc.wantMilli)
			}
			if tc.wantNilStatus {
				if status := historicalBorrowingStatus(&cqImpl.resourceNode, hbBaseTime); status != nil {
					t.Fatalf("expected nil status after decay, got %v", status)
				}
			}
			if tc.wantZeroDRS {
				if drs := dominantResourceShare(cqImpl, nil); !drs.IsZero() {
					t.Fatalf("expected zero DRS after decay, got %v", drs)
				}
			}
		})
	}
}

func TestHistoricalBorrowingAdditiveOfInstantAndHistory(t *testing.T) {
	const sharePerCore = 1000.0 / 30.0
	cases := map[string]struct {
		history          int64
		usage            int64
		zeroWeight       bool
		wantCores        float64
		wantInstantCores float64
		wantBorrowing    bool
	}{
		"history adds to smaller instantaneous borrowing": {history: 5, usage: 12, wantCores: 7, wantInstantCores: 2, wantBorrowing: true},
		"history adds to larger instantaneous borrowing":  {history: 5, usage: 18, wantCores: 13, wantInstantCores: 8, wantBorrowing: true},
		"history and instantaneous match":                 {history: 5, usage: 15, wantCores: 10, wantInstantCores: 5, wantBorrowing: true},
		"no instantaneous borrowing":                      {history: 5, usage: 8, wantCores: 5, wantInstantCores: 0, wantBorrowing: false},
		"no history, instantaneous only":                  {history: 0, usage: 14, wantCores: 4, wantInstantCores: 4, wantBorrowing: true},
		"no history, no instantaneous borrowing":          {history: 0, usage: 10, wantCores: 0, wantInstantCores: 0, wantBorrowing: false},
		"zero weight within quota ignores history":        {history: 5, usage: 8, zeroWeight: true, wantCores: 0, wantInstantCores: 0, wantBorrowing: false},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cache := newHistoricalBorrowingCache(t)
			cqImpl := cache.hm.ClusterQueue("cq")
			if tc.history > 0 {
				seedCPUHistory(&cqImpl.resourceNode, cpuCores(tc.history))
			}
			if tc.zeroWeight {
				cqImpl.FairWeight = 0
			}
			addUsage(cqImpl, cpuFR, cpuCores(tc.usage))

			drs := dominantResourceShare(cqImpl, nil)
			if got, want := drs.PreciseWeightedShare(), tc.wantCores*sharePerCore; math.Abs(got-want) > 1e-9 {
				t.Fatalf("PreciseWeightedShare() = %v, want %v", got, want)
			}
			if got, want := drs.WithoutHistory().PreciseWeightedShare(), tc.wantInstantCores*sharePerCore; math.Abs(got-want) > 1e-9 {
				t.Fatalf("WithoutHistory().PreciseWeightedShare() = %v, want %v", got, want)
			}
			if got := drs.IsBorrowing(); got != tc.wantBorrowing {
				t.Fatalf("IsBorrowing() = %v, want %v", got, tc.wantBorrowing)
			}
		})
	}
}

func TestHistoricalBorrowingAggregatesMultipleFlavors(t *testing.T) {
	cache := newTwoFlavorCache(t)
	cqImpl := cache.hm.ClusterQueue("cq")
	addUsage(cqImpl, resources.FlavorResource{Flavor: "f1", Resource: corev1.ResourceCPU}, cpuCores(15))
	addUsage(cqImpl, resources.FlavorResource{Flavor: "f2", Resource: corev1.ResourceCPU}, cpuCores(13))

	sampleCQAfter(cache, "cq", halfLife)
	hb := cqImpl.getResourceNode().HistoricalBorrowing
	if len(hb) != 1 || hb[corev1.ResourceCPU] != 4000 {
		t.Fatalf("expected single aggregated cpu EMA of 4 cores after half-life sample, got %v", hb)
	}
}

func TestHistoricalBorrowingConvergesUnderSustainedBorrowing(t *testing.T) {
	cache := newHistoricalBorrowingCache(t)
	cqImpl := cache.hm.ClusterQueue("cq")
	addUsage(cqImpl, cpuFR, cpuCores(15))

	tick := halfLife / 4
	var prev float64
	for range 100 {
		sampleCQAfter(cache, "cq", tick)
		got := cpuHistory(cqImpl.getResourceNode())
		if got < prev {
			t.Fatalf("EMA decreased under sustained borrowing: %v -> %v", prev, got)
		}
		prev = got
	}
	if prev <= 5000*0.99 || prev > 5000+1e-6 {
		t.Fatalf("EMA did not converge to ~5000 milliCPU: got %v", prev)
	}
}

// TestHistoricalBorrowingHierarchyGuards verifies an explicit child Cohort
// records borrowing, while root Cohorts, standalone CQs, implicit Cohorts, and
// cyclic Cohorts never record false borrowing.
func TestHistoricalBorrowingHierarchyGuards(t *testing.T) {
	cases := map[string]struct {
		run         func(t *testing.T, cache *Cache) (*kueue.HistoricalBorrowingStatus, bool, float64)
		wantSampled bool
		wantMilli   float64
	}{
		"explicit child cohort borrows from parent": {
			run: func(t *testing.T, cache *Cache) (*kueue.HistoricalBorrowingStatus, bool, float64) {
				_ = cache.AddOrUpdateCohort(utiltestingapi.MakeCohort("root").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "40").Obj()).Obj())
				child := singleFlavorCohort()
				child.Spec.ParentName = "root"
				_ = cache.AddOrUpdateCohort(child)
				cohortImpl := cache.hm.Cohort("cohort")
				addUsage(cohortImpl, cpuFR, cohortImpl.getResourceNode().SubtreeQuota[cpuFR].Add(cpuCores(5)))
				status, sampled := sampleCohortAfter(cache, "cohort", halfLife)
				return status, sampled, cpuHistory(cohortImpl.getResourceNode())
			},
			wantSampled: true,
			wantMilli:   2500,
		},
		"root cohort without parent does not record borrowing": {
			run: func(_ *testing.T, cache *Cache) (*kueue.HistoricalBorrowingStatus, bool, float64) {
				cohortImpl := cache.hm.Cohort("cohort")
				addUsage(cohortImpl, cpuFR, cohortImpl.getResourceNode().SubtreeQuota[cpuFR].Add(cpuCores(5)))
				status, sampled := sampleCohortAfter(cache, "cohort", halfLife)
				return status, sampled, cpuHistory(cohortImpl.getResourceNode())
			},
			wantSampled: true,
			wantMilli:   0,
		},
		"standalone CQ decays old history without recording borrowing": {
			run: func(t *testing.T, cache *Cache) (*kueue.HistoricalBorrowingStatus, bool, float64) {
				solo := utiltestingapi.MakeClusterQueue("solo").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "10").Obj()).Obj()
				withHBStatus(&solo.Status.FairSharing, 4000, hbBaseTime)
				_ = cache.AddClusterQueue(t.Context(), solo)
				soloImpl := cache.hm.ClusterQueue("solo")
				soloImpl.resourceNode.Usage[cpuFR] = cpuCores(15)
				status, sampled := sampleCQAfter(cache, "solo", halfLife)
				return status, sampled, cpuHistory(soloImpl.getResourceNode())
			},
			wantSampled: true,
			wantMilli:   2000,
		},
		"implicit cohort skipped before AddOrUpdateCohort": {
			run: func(t *testing.T, cache *Cache) (*kueue.HistoricalBorrowingStatus, bool, float64) {
				_ = cache.AddClusterQueue(t.Context(), utiltestingapi.MakeClusterQueue("m").Cohort("imp").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "5").Obj()).Obj())
				status, _, sampled := cache.SyncCohortHistoricalBorrowing("imp", cpuHistoryStatus(5000), hbBaseTime.Add(halfLife), true)
				return status, sampled, cpuHistory(cache.hm.Cohort("imp").getResourceNode())
			},
			wantSampled: false,
			wantMilli:   0,
		},
		"cyclic cohort skipped": {
			run: func(_ *testing.T, cache *Cache) (*kueue.HistoricalBorrowingStatus, bool, float64) {
				_ = cache.AddOrUpdateCohort(utiltestingapi.MakeCohort("cycle").Parent("cycle").Obj())
				status, _, sampled := cache.SyncCohortHistoricalBorrowing("cycle", cpuHistoryStatus(5000), hbBaseTime.Add(halfLife), true)
				return status, sampled, cpuHistory(cache.hm.Cohort("cycle").getResourceNode())
			},
			wantSampled: false,
			wantMilli:   0,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cache := newHistoricalBorrowingCache(t)
			status, sampled, gotMilli := tc.run(t, cache)
			if sampled != tc.wantSampled || gotMilli != tc.wantMilli {
				t.Fatalf("got (sampled=%v, milli=%v), want (%v, %v)", sampled, gotMilli, tc.wantSampled, tc.wantMilli)
			}
			if (tc.wantMilli == 0) != (status == nil) {
				t.Fatalf("status = %v, wantMilli = %v", status, tc.wantMilli)
			}
		})
	}
}

func TestHistoricalBorrowingSubUnitPrecision(t *testing.T) {
	dayHalfLifeCfg := func() *configapi.HistoricalBorrowingConfig {
		cfg := historicalBorrowingCfg()
		cfg.BorrowingHalfLifeTime = metav1.Duration{Duration: 24 * time.Hour}
		return cfg
	}

	t.Run("keeps sub-unit single-tick contributions and decays over half-life", func(t *testing.T) {
		cache := newGPUCache(t, dayHalfLifeCfg())
		cqImpl := cache.hm.ClusterQueue("cq")
		addUsage(cqImpl, hbGPUFR, resources.NewAmount(1))

		sampleCQAfter(cache, "cq", time.Minute)
		want := borrowingAlphaRate(time.Minute.Seconds(), (24 * time.Hour).Seconds())
		if got := cqImpl.getResourceNode().HistoricalBorrowing[hbGPU]; math.Abs(got-want) > 1e-12 {
			t.Fatalf("GPU EMA after one tick = %v, want %v", got, want)
		}
		removeUsage(cqImpl, hbGPUFR, resources.NewAmount(1))
		if drs := dominantResourceShare(cqImpl, nil); drs.IsZero() {
			t.Fatalf("expected sub-unit GPU history to raise the share, got %+v", drs)
		}

		cqImpl.resourceNode.HistoricalBorrowing[hbGPU] = 100
		for range 24 * 60 {
			sampleCQAfter(cache, "cq", time.Minute)
		}
		if got := cqImpl.getResourceNode().HistoricalBorrowing[hbGPU]; math.Abs(got-50) > 1e-6 {
			t.Fatalf("GPU EMA after one half-life = %v, want 50", got)
		}
	})

	t.Run("round-trips sub-unit values through persisted status", func(t *testing.T) {
		src := newGPUCache(t, dayHalfLifeCfg()).hm.ClusterQueue("cq")
		ensureHistoricalBorrowingMap(&src.resourceNode)
		src.resourceNode.HistoricalBorrowing[corev1.ResourceCPU] = 0.5
		src.resourceNode.HistoricalBorrowing[hbGPU] = 0.25

		status := historicalBorrowingStatus(&src.resourceNode, hbBaseTime.Add(time.Second))
		dst := newGPUCache(t, dayHalfLifeCfg())
		loadCQ(dst, "cq", status)

		got := dst.hm.ClusterQueue("cq").getResourceNode().HistoricalBorrowing
		if len(got) != 2 || math.Abs(got[corev1.ResourceCPU]-0.5) > 1e-9 || math.Abs(got[hbGPU]-0.25) > 1e-9 {
			t.Fatalf("restored history = %v, want cpu 0.5m and GPU 0.25", got)
		}
	})
}

func TestHistoricalBorrowingSamplingClock(t *testing.T) {
	interval := historicalBorrowingCfg().BorrowingSamplingInterval.Duration
	sample := func(c *Cache, at time.Time) (time.Duration, bool) {
		_, requeueAfter, sampled := c.SyncClusterQueueHistoricalBorrowing("cq", nil, at, true)
		return requeueAfter, sampled
	}

	t.Run("burst within an interval samples once and ignores echoed write", func(t *testing.T) {
		cache := newHistoricalBorrowingCache(t)
		cqImpl := cache.hm.ClusterQueue("cq")
		addUsage(cqImpl, cpuFR, cpuCores(15))

		if wait, sampled := sample(cache, hbBaseTime.Add(interval/2)); sampled || wait != interval/2 {
			t.Fatalf("before interval = (%v, %v), want (%v, false)", wait, sampled, interval/2)
		}
		at := hbBaseTime.Add(interval)
		written, wait, sampled := cache.SyncClusterQueueHistoricalBorrowing("cq", nil, at, true)
		if !sampled || wait != interval || written == nil {
			t.Fatalf("at interval = (%v, %v, %v), want sampled", written, wait, sampled)
		}
		want := cpuHistory(cqImpl.getResourceNode())
		echoed := cpuHistoryStatus(1)
		echoed.LastUpdate = written.LastUpdate
		if _, wait, sampled := cache.SyncClusterQueueHistoricalBorrowing("cq", echoed, at.Add(interval/2), true); sampled || wait != interval/2 {
			t.Fatalf("after echoed write = (%v, %v), want (%v, false)", wait, sampled, interval/2)
		}
		if got := cpuHistory(cqImpl.getResourceNode()); got != want {
			t.Fatalf("EMA changed on echoed/burst call: %v, want %v", got, want)
		}
	})

	t.Run("restored LastUpdate and future LastUpdate", func(t *testing.T) {
		cache := newHistoricalBorrowingCache(t)
		delete(cache.hb.lastSample, historicalSeededKey("cq", "cq"))
		status := cpuHistoryStatus(8000)
		status.LastUpdate = metav1.NewTime(hbBaseTime.Add(-halfLife))
		cache.SyncClusterQueueHistoricalBorrowing("cq", status, hbBaseTime, false)

		if _, sampled := sample(cache, hbBaseTime); !sampled || cpuHistory(cache.hm.ClusterQueue("cq").getResourceNode()) != 4000 {
			t.Fatalf("expected immediate half-life decay to 4000m")
		}

		future := cpuHistoryStatus(8000)
		future.LastUpdate = metav1.NewTime(hbBaseTime.Add(time.Hour))
		cache.SyncClusterQueueHistoricalBorrowing("cq", future, hbBaseTime, false)
		if wait, sampled := sample(cache, hbBaseTime.Add(2*interval)); sampled || wait != interval {
			t.Fatalf("future LastUpdate = (%v, %v), want (%v, false)", wait, sampled, interval)
		}
	})
}

func TestHistoricalBorrowingMetrics(t *testing.T) {
	t.Run("reports API units in k=0 shadow mode, resyncs custom labels/role, and clears on decay", func(t *testing.T) {
		t.Cleanup(func() { metrics.InitMetricVectors(nil) })
		features.SetFeatureGateDuringTest(t, features.HistoricalBorrowingFairSharing, true)
		features.SetFeatureGateDuringTest(t, features.CustomMetricLabels, true)

		ctx, log := utiltesting.ContextWithLog(t)
		customLabels := metrics.NewCustomLabels([]configapi.ControllerMetricsCustomLabel{
			{Name: "team", SourceKind: new(configapi.SourceKindClusterQueue)},
			{Name: "dept", SourceKind: new(configapi.SourceKindCohort)},
		})
		elected := make(chan struct{})
		tracker := roletracker.NewRoleTracker(elected)
		cache := New(
			utiltesting.NewFakeClient(),
			WithFairSharing(true),
			WithResourceMetrics(true),
			WithCustomLabels(customLabels),
			WithRoleTracker(tracker),
			withHistoricalBorrowing(historicalBorrowingCfgK(0)),
		)
		cache.hb.clock = testingclock.NewFakeClock(hbBaseTime)
		cache.AddOrUpdateResourceFlavor(log, utiltestingapi.MakeResourceFlavor("default").Obj())

		_ = cache.AddOrUpdateCohort(utiltestingapi.MakeCohort("root").
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "40").Obj()).Obj())
		cohort := singleFlavorCohort()
		cohort.Spec.ParentName = "root"
		cohort.Labels = map[string]string{"dept": "eng"}
		withHBStatus(&cohort.Status.FairSharing, 4000, hbBaseTime)
		customLabels.CohortStore("cohort", cohort.Labels, nil)
		_ = cache.AddOrUpdateCohort(cohort)

		cq := singleFlavorCQ()
		cq.Labels = map[string]string{"team": "alpha"}
		withHBStatus(&cq.Status.FairSharing, 5000, hbBaseTime)
		customLabels.CQStore("cq", cq.Labels, nil)
		_ = cache.AddClusterQueue(ctx, cq)

		// Restored in API units (cores) even at k=0.
		if dps := testingmetrics.CollectFilteredGaugeVec(
			metrics.ClusterQueueHistoricalBorrowing,
			map[string]string{"cluster_queue": "cq", "custom_team": "alpha"},
		); len(dps) != 1 ||
			dps[0].Value != 5.0 {
			t.Fatalf("CQ metric on add = %+v, want 5.0", dps)
		}
		if dps := testingmetrics.CollectFilteredGaugeVec(metrics.CohortHistoricalBorrowing, map[string]string{"cohort": "cohort", "custom_dept": "eng"}); len(dps) != 1 || dps[0].Value != 4.0 {
			t.Fatalf("Cohort metric on add = %+v, want 4.0", dps)
		}

		// Role + custom label transition resyncs both gauges.
		close(elected)
		tracker.Start(ctx, log)
		customLabels.CQStore("cq", map[string]string{"team": "beta"}, nil)
		customLabels.CohortStore("cohort", map[string]string{"dept": "ml"}, nil)
		metrics.ClearGaugeMetricsForRole(roletracker.RoleFollower)
		cache.ResyncGaugeMetrics(log)
		if got := len(
			testingmetrics.CollectFilteredGaugeVec(metrics.ClusterQueueHistoricalBorrowing, map[string]string{"cluster_queue": "cq", "replica_role": roletracker.RoleLeader, "custom_team": "beta"}),
		); got != 1 {
			t.Fatalf("resynced CQ series = %d, want 1", got)
		}
		if got := len(
			testingmetrics.CollectFilteredGaugeVec(metrics.CohortHistoricalBorrowing, map[string]string{"cohort": "cohort", "replica_role": roletracker.RoleLeader, "custom_dept": "ml"}),
		); got != 1 {
			t.Fatalf("resynced Cohort series = %d, want 1", got)
		}

		// Decay below epsilon deletes both series.
		sampleCQAfter(cache, "cq", 30*halfLife)
		sampleCohortAfter(cache, "cohort", 30*halfLife)
		if got := len(testingmetrics.CollectFilteredGaugeVec(metrics.ClusterQueueHistoricalBorrowing, map[string]string{"cluster_queue": "cq"})); got != 0 {
			t.Fatalf("CQ series after decay = %d, want 0", got)
		}
		if got := len(testingmetrics.CollectFilteredGaugeVec(metrics.CohortHistoricalBorrowing, map[string]string{"cohort": "cohort"})); got != 0 {
			t.Fatalf("Cohort series after decay = %d, want 0", got)
		}
	})

	t.Run("respects WithResourceMetrics and feature gate", func(t *testing.T) {
		for name, tc := range map[string]struct {
			gate, resMetrics bool
			wantCQ, wantCh   int
		}{
			"resource metrics off suppresses CQ only": {gate: true, resMetrics: false, wantCQ: 0, wantCh: 1},
			"gate off suppresses both":                {gate: false, resMetrics: true, wantCQ: 0, wantCh: 0},
		} {
			t.Run(name, func(t *testing.T) {
				t.Cleanup(func() { metrics.InitMetricVectors(nil) })
				features.SetFeatureGateDuringTest(t, features.HistoricalBorrowingFairSharing, tc.gate)
				cache := New(utiltesting.NewFakeClient(), WithFairSharing(true), WithResourceMetrics(tc.resMetrics), withHistoricalBorrowing(historicalBorrowingCfg()))
				cache.hb.clock = testingclock.NewFakeClock(hbBaseTime)

				cohort, cq := singleFlavorCohort(), singleFlavorCQ()
				withHBStatus(&cohort.Status.FairSharing, 2000, hbBaseTime)
				withHBStatus(&cq.Status.FairSharing, 3000, hbBaseTime)
				_ = cache.AddOrUpdateCohort(cohort)
				_ = cache.AddClusterQueue(t.Context(), cq)

				if got := len(testingmetrics.CollectFilteredGaugeVec(metrics.ClusterQueueHistoricalBorrowing, map[string]string{"cluster_queue": "cq"})); got != tc.wantCQ {
					t.Fatalf("CQ series = %d, want %d", got, tc.wantCQ)
				}
				if got := len(testingmetrics.CollectFilteredGaugeVec(metrics.CohortHistoricalBorrowing, map[string]string{"cohort": "cohort"})); got != tc.wantCh {
					t.Fatalf("Cohort series = %d, want %d", got, tc.wantCh)
				}
			})
		}
	})
}
