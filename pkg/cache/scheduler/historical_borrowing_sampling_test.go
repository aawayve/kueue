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

	configapi "sigs.k8s.io/kueue/apis/config/v1beta2"
	"sigs.k8s.io/kueue/pkg/resources"
)

// TestHistoricalBorrowingSampleAndDecay covers single-CQ sampling scenarios:
// zero half-life no-op, deterministic half-life blend, decay below epsilon to
// zero, and seeding to zero when status is nil.
func TestHistoricalBorrowingSampleAndDecay(t *testing.T) {
	cases := map[string]struct {
		run             func(c *Cache, cq *clusterQueue)
		wantMilli       float64
		wantCleared     bool
		wantNilStatus   bool
		wantZeroDRS     bool
	}{
		"zero half-life is a no-op": {
			run: func(_ *Cache, cq *clusterQueue) {
				addUsage(cq, cpuFR, cpuCores(15))
				sampleHistoricalBorrowing(&cq.resourceNode, time.Minute, 0)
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
				if status := historicalBorrowingStatus(&cqImpl.resourceNode, time.Now()); status != nil {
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

// TestHistoricalBorrowingAdditiveOfInstantAndHistory checks that the DRS share
// reflects the additive blend current + k*EMA per resource (k defaults to 1),
// while WithoutHistory reflects current borrowing only and zero-weight nodes
// ignore history when within nominal quota.
func TestHistoricalBorrowingAdditiveOfInstantAndHistory(t *testing.T) {
	// cq has nominal cpu 10 and cohort has nominal cpu 20 (subtree quota = 30 cores).
	const sharePerCore = 1000.0 / 30.0
	cases := map[string]struct {
		history          int64
		usage            int64
		zeroWeight       bool
		wantCores        float64
		wantInstantCores float64
		wantBorrowing    bool
	}{
		"history adds to smaller instantaneous borrowing": {
			history:          5,
			usage:            12, // borrows 2, plus history 5
			wantCores:        7,
			wantInstantCores: 2,
			wantBorrowing:    true,
		},
		"history adds to larger instantaneous borrowing": {
			history:          5,
			usage:            18, // borrows 8, plus history 5
			wantCores:        13,
			wantInstantCores: 8,
			wantBorrowing:    true,
		},
		"history and instantaneous match": {
			history:          5,
			usage:            15, // borrows 5, plus history 5
			wantCores:        10,
			wantInstantCores: 5,
			wantBorrowing:    true,
		},
		"no instantaneous borrowing": {
			history:          5,
			usage:            8, // borrows 0 (below quota 10), plus history 5
			wantCores:        5,
			wantInstantCores: 0,
			wantBorrowing:    false,
		},
		"no history, instantaneous only": {
			history:          0,
			usage:            14, // borrows 4
			wantCores:        4,
			wantInstantCores: 4,
			wantBorrowing:    true,
		},
		"no history, no instantaneous borrowing": {
			history:          0,
			usage:            10, // borrows 0 (exactly at quota 10)
			wantCores:        0,
			wantInstantCores: 0,
			wantBorrowing:    false,
		},
		"zero weight within quota ignores history": {
			history:          5,
			usage:            8,
			zeroWeight:       true,
			wantCores:        0,
			wantInstantCores: 0,
			wantBorrowing:    false,
		},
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

// TestSampleAggregatesMultipleFlavors verifies borrowing on multiple flavors of
// the same resource aggregates into a single per-resource EMA entry.
func TestSampleAggregatesMultipleFlavors(t *testing.T) {
	cache := newTwoFlavorCache(t)
	cqImpl := cache.hm.ClusterQueue("cq")
	f1 := resources.FlavorResource{Flavor: "f1", Resource: corev1.ResourceCPU}
	f2 := resources.FlavorResource{Flavor: "f2", Resource: corev1.ResourceCPU}
	addUsage(cqImpl, f1, cpuCores(15)) // borrow 5 on f1
	addUsage(cqImpl, f2, cpuCores(13)) // borrow 3 on f2

	sampleCQAfter(cache, "cq", halfLife)
	hb := cqImpl.getResourceNode().HistoricalBorrowing
	if len(hb) != 1 || hb[corev1.ResourceCPU] != 4000 {
		t.Fatalf("expected single aggregated cpu EMA of 4 cores after half-life sample, got %v", hb)
	}
}

// TestHistoricalBorrowingConvergesUnderSustainedBorrowing verifies the EMA rises
// monotonically toward the sustained instantaneous borrowing (convergence).
func TestHistoricalBorrowingConvergesUnderSustainedBorrowing(t *testing.T) {
	cache := newHistoricalBorrowingCache(t)
	cqImpl := cache.hm.ClusterQueue("cq")
	addUsage(cqImpl, cpuFR, cpuCores(15)) // sustained borrow of 5 cores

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
	const target = 5000.0
	if prev <= target*0.99 || prev > target+1e-6 {
		t.Fatalf("EMA did not converge to ~%v milliCPU: got %v", target, prev)
	}
}

// TestSampleCohortHistoricalBorrowing verifies the cohort node EMA is populated
// from cohort-level borrowing.
func TestSampleCohortHistoricalBorrowing(t *testing.T) {
	cache := newHistoricalBorrowingCache(t)
	cohortImpl := cache.hm.Cohort("cohort")
	quota := cohortImpl.getResourceNode().SubtreeQuota[cpuFR]
	addUsage(cohortImpl, cpuFR, quota.Add(cpuCores(5))) // cohort borrows 5 cores

	status, found := sampleCohortAfter(cache, "cohort", halfLife)
	if !found {
		t.Fatal("expected cohort to be found in cache")
	}

	// 0.5 * 5 cores = 2.5 cores = 2500 milli.
	if got := cpuHistory(cohortImpl.getResourceNode()); got != 2500 {
		t.Fatalf("cohort EMA after half-life sample = %v, want 2500", got)
	}
	if status == nil || status.BorrowedResources.Cpu().MilliValue() != 2500 {
		t.Fatalf("expected persisted cohort status of 2500m, got %v", status)
	}
}

// TestHistoricalBorrowingSubUnitPrecision verifies float64 EMA precision for
// whole-unit resources (GPUs) with long half-lives: sub-unit single-tick
// contributions, accurate multi-tick half-life decay, and sub-unit status
// persistence round-trip.
func TestHistoricalBorrowingSubUnitPrecision(t *testing.T) {
	dayHalfLifeCfg := func() *configapi.HistoricalBorrowingConfig {
		cfg := historicalBorrowingCfg()
		cfg.BorrowingHalfLifeTime = metav1.Duration{Duration: 24 * time.Hour}
		return cfg
	}

	t.Run("keeps sub-unit single-tick contributions", func(t *testing.T) {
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
	})

	t.Run("decays by half over per-minute ticks across a full half-life", func(t *testing.T) {
		cache := newGPUCache(t, dayHalfLifeCfg())
		cqImpl := cache.hm.ClusterQueue("cq")
		ensureHistoricalBorrowingMap(&cqImpl.resourceNode)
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

		status := historicalBorrowingStatus(&src.resourceNode, time.Now())
		dst := newGPUCache(t, dayHalfLifeCfg())
		status.LastUpdate = metav1.NewTime(time.Now().Add(time.Second))
		loadCQ(dst, "cq", status)

		got := dst.hm.ClusterQueue("cq").getResourceNode().HistoricalBorrowing
		if len(got) != 2 || math.Abs(got[corev1.ResourceCPU]-0.5) > 1e-9 || math.Abs(got[hbGPU]-0.25) > 1e-9 {
			t.Fatalf("restored history = %v, want cpu 0.5 milli and GPU 0.25 (status %v)", got, status.BorrowedResources)
		}
	})
}

// TestHistoricalBorrowingSamplingClock verifies sampling is timed from the
// in-memory clock: repeated calls within an interval (e.g. a burst of object
// events) sample once, the leader ignores its own echoed status write, a
// restored LastUpdate drives the first elapsed, and a LastUpdate in the future
// waits instead of sampling.
func TestHistoricalBorrowingSamplingClock(t *testing.T) {
	t0 := time.Now()
	interval := historicalBorrowingCfg().BorrowingSamplingInterval.Duration
	key := historicalSeededKey("cq", "cq")
	sample := func(c *Cache, at time.Time) (time.Duration, bool) {
		_, requeueAfter, sampled := c.SyncCQHistoricalBorrowing("cq", nil, at, true)
		return requeueAfter, sampled
	}

	t.Run("burst within an interval samples once", func(t *testing.T) {
		cache := newHistoricalBorrowingCache(t)
		cqImpl := cache.hm.ClusterQueue("cq")
		addUsage(cqImpl, cpuFR, cpuCores(15))
		cache.hb.lastSample[key] = t0

		if wait, sampled := sample(cache, t0.Add(interval/2)); sampled || wait != interval/2 {
			t.Fatalf("before the first interval = (wait=%v, sampled=%v), want (%v, false)", wait, sampled, interval/2)
		}
		if got := cpuHistory(cqImpl.getResourceNode()); got != 0 {
			t.Fatalf("EMA sampled before the interval elapsed: %v", got)
		}
		at := t0.Add(interval)
		if wait, sampled := sample(cache, at); !sampled || wait != interval {
			t.Fatalf("once the interval elapsed = (wait=%v, sampled=%v), want (%v, true)", wait, sampled, interval)
		}
		want := cpuHistory(cqImpl.getResourceNode())
		for range 5 {
			if wait, sampled := sample(cache, at); sampled || wait != interval {
				t.Fatalf("repeated sample at the same time: (wait=%v, sampled=%v), want (%v, false)", wait, sampled, interval)
			}
		}
		if got := cpuHistory(cqImpl.getResourceNode()); got != want {
			t.Fatalf("repeated calls re-sampled the EMA: %v, want %v", got, want)
		}
	})

	t.Run("leader ignores own echoed write", func(t *testing.T) {
		cache := newHistoricalBorrowingCache(t)
		cqImpl := cache.hm.ClusterQueue("cq")
		addUsage(cqImpl, cpuFR, cpuCores(15))
		now := t0.Truncate(time.Second).Add(time.Hour)
		written, _, _ := cache.SyncCQHistoricalBorrowing("cq", nil, now, true)
		if written == nil {
			t.Fatal("expected a sample to be written")
		}
		want := cpuHistory(cqImpl.getResourceNode())
		echoed := cpuHistoryStatus(1)
		echoed.LastUpdate = written.LastUpdate
		if _, wait, sampled := cache.SyncCQHistoricalBorrowing("cq", echoed, now.Add(interval/2), true); sampled || wait != interval/2 {
			t.Fatalf("after own write = (wait=%v, sampled=%v), want (%v, false)", wait, sampled, interval/2)
		}
		if got := cpuHistory(cqImpl.getResourceNode()); got != want {
			t.Fatalf("leader reloaded its own write: %v, want %v", got, want)
		}
	})

	t.Run("restored LastUpdate drives the first elapsed", func(t *testing.T) {
		cache := newHistoricalBorrowingCache(t)
		status := cpuHistoryStatus(8000)
		status.LastUpdate = metav1.NewTime(t0.Add(-halfLife))
		delete(cache.hb.lastSample, key)
		cache.SyncCQHistoricalBorrowing("cq", status, t0, false)

		if _, sampled := sample(cache, t0); !sampled {
			t.Fatal("expected an immediate sample after a restart")
		}
		if got := cpuHistory(cache.hm.ClusterQueue("cq").getResourceNode()); got != 4000 {
			t.Fatalf("EMA after a half-life of downtime = %v, want 4000", got)
		}
	})

	t.Run("future LastUpdate waits", func(t *testing.T) {
		cache := newHistoricalBorrowingCache(t)
		status := cpuHistoryStatus(8000)
		status.LastUpdate = metav1.NewTime(t0.Add(time.Hour))
		loadCQ(cache, "cq", status)

		if wait, sampled := sample(cache, t0.Add(2*interval)); sampled || wait != interval {
			t.Fatalf("with a future LastUpdate = (wait=%v, sampled=%v), want (%v, false)", wait, sampled, interval)
		}
		if got := cpuHistory(cache.hm.ClusterQueue("cq").getResourceNode()); got != 8000 {
			t.Fatalf("EMA moved with a future LastUpdate: %v, want 8000", got)
		}
	})
}
