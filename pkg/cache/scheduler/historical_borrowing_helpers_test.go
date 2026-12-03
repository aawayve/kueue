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
	"strconv"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	testingclock "k8s.io/utils/clock/testing"

	configapi "sigs.k8s.io/kueue/apis/config/v1beta2"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/resources"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
)

const halfLife = time.Hour

var hbBaseTime = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func cpuHistory(rn resourceNode) float64 {
	return rn.HistoricalBorrowing[corev1.ResourceCPU]
}

func hbNow(c *Cache) time.Time {
	if c.hb.clock != nil {
		return c.hb.clock.Now()
	}
	return hbBaseTime
}

func sampleCQAfter(c *Cache, name kueue.ClusterQueueReference, elapsed time.Duration) (*kueue.HistoricalBorrowingStatus, bool) {
	c.initHistoricalBorrowingLastSampleLocked()
	key := historicalSeededKey("cq", string(name))
	base, ok := c.hb.lastSample[key]
	if !ok {
		base = hbNow(c)
	}
	at := base.Add(elapsed)
	if clk, ok := c.hb.clock.(*testingclock.FakeClock); ok && at.After(clk.Now()) {
		clk.SetTime(at)
	}
	status, _, sampled := c.SyncClusterQueueHistoricalBorrowing(name, nil, at, true)
	return status, sampled
}

func sampleCohortAfter(c *Cache, name kueue.CohortReference, elapsed time.Duration) (*kueue.HistoricalBorrowingStatus, bool) {
	c.initHistoricalBorrowingLastSampleLocked()
	key := historicalSeededKey("cohort", string(name))
	base, ok := c.hb.lastSample[key]
	if !ok {
		base = hbNow(c)
	}
	at := base.Add(elapsed)
	if clk, ok := c.hb.clock.(*testingclock.FakeClock); ok && at.After(clk.Now()) {
		clk.SetTime(at)
	}
	status, _, sampled := c.SyncCohortHistoricalBorrowing(name, nil, at, true)
	return status, sampled
}

func loadCQ(c *Cache, name kueue.ClusterQueueReference, status *kueue.HistoricalBorrowingStatus) {
	c.SyncClusterQueueHistoricalBorrowing(name, status, hbNow(c), false)
}

func loadCohort(c *Cache, name kueue.CohortReference, status *kueue.HistoricalBorrowingStatus) {
	c.SyncCohortHistoricalBorrowing(name, status, hbNow(c), false)
}

func historicalBorrowingCfg() *configapi.HistoricalBorrowingConfig {
	return &configapi.HistoricalBorrowingConfig{
		BorrowingHalfLifeTime:     metav1.Duration{Duration: halfLife},
		BorrowingSamplingInterval: metav1.Duration{Duration: time.Minute},
	}
}

func historicalBorrowingCfgK(k float64) *configapi.HistoricalBorrowingConfig {
	cfg := historicalBorrowingCfg()
	cfg.BorrowingHistoryWeight = new(resource.MustParse(strconv.FormatFloat(k, 'f', -1, 64)))
	return cfg
}

func cpuCores(n int64) resources.Amount {
	return resources.NewAmount(n * 1000)
}

func cpuHistoryStatus(milli int64) *kueue.HistoricalBorrowingStatus {
	return &kueue.HistoricalBorrowingStatus{
		BorrowedResources: corev1.ResourceList{
			corev1.ResourceCPU: resources.NewResourceFormatter().ResourceQuantity(corev1.ResourceCPU, milli),
		},
		LastUpdate: metav1.NewTime(hbBaseTime.Add(time.Second)),
	}
}

func withHBStatus(fs **kueue.FairSharingStatus, milli int64, lastUpdate time.Time) {
	s := cpuHistoryStatus(milli)
	s.LastUpdate = metav1.NewTime(lastUpdate)
	*fs = &kueue.FairSharingStatus{HistoricalBorrowingStatus: s}
}

func singleFlavorCQ() *kueue.ClusterQueue {
	return utiltestingapi.MakeClusterQueue("cq").
		ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "10").Obj()).
		Cohort("cohort").
		Obj()
}

func singleFlavorCohort() *kueue.Cohort {
	return utiltestingapi.MakeCohort("cohort").
		ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "20").Obj()).
		Obj()
}

type cqSpec struct {
	name    string
	nominal string
	weight  float64
}

func newSingleFlavorCache(t *testing.T, cfg *configapi.HistoricalBorrowingConfig, cohortNominal string, cqs ...cqSpec) *Cache {
	t.Helper()
	features.SetFeatureGateDuringTest(t, features.HistoricalBorrowingFairSharing, true)

	ctx, log := utiltesting.ContextWithLog(t)
	cohort := utiltestingapi.MakeCohort("cohort").
		ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, cohortNominal).Obj()).
		Obj()
	cache := New(utiltesting.NewFakeClient(), WithFairSharing(true), withHistoricalBorrowing(cfg))
	cache.hb.clock = testingclock.NewFakeClock(hbBaseTime)
	cache.AddOrUpdateResourceFlavor(log, utiltestingapi.MakeResourceFlavor("default").Obj())
	if err := cache.AddOrUpdateCohort(cohort); err != nil {
		t.Fatalf("AddOrUpdateCohort: %v", err)
	}
	for _, spec := range cqs {
		cqW := utiltestingapi.MakeClusterQueue(spec.name).
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, spec.nominal).Obj()).
			Cohort("cohort")
		if spec.weight != 0 {
			cqW = cqW.FairWeight(resource.MustParse(strconv.FormatFloat(spec.weight, 'f', -1, 64)))
		}
		if err := cache.AddClusterQueue(ctx, cqW.Obj()); err != nil {
			t.Fatalf("AddClusterQueue %s: %v", spec.name, err)
		}
	}
	return cache
}

func newHistoricalBorrowingCache(t *testing.T) *Cache {
	return newSingleFlavorCache(t, historicalBorrowingCfg(), "20", cqSpec{name: "cq", nominal: "10"})
}

func newTwoCQCohortCache(t *testing.T) *Cache {
	return newSingleFlavorCache(t, historicalBorrowingCfg(), "20",
		cqSpec{name: "cqA", nominal: "5"}, cqSpec{name: "cqB", nominal: "5"})
}

func newCatchupCache(t *testing.T, cfg *configapi.HistoricalBorrowingConfig, wA, wB float64) *Cache {
	return newSingleFlavorCache(t, cfg, "100",
		cqSpec{name: "cqA", nominal: "0", weight: wA}, cqSpec{name: "cqB", nominal: "0", weight: wB})
}

const hbGPU = corev1.ResourceName("example.com/gpu")

var hbGPUFR = resources.FlavorResource{Flavor: "default", Resource: hbGPU}

func newGPUCache(t *testing.T, cfg *configapi.HistoricalBorrowingConfig) *Cache {
	t.Helper()
	features.SetFeatureGateDuringTest(t, features.HistoricalBorrowingFairSharing, true)

	ctx, log := utiltesting.ContextWithLog(t)
	gpuQuotas := func(nominal string) kueue.FlavorQuotas {
		return *utiltestingapi.MakeFlavorQuotas("default").Resource(hbGPU, nominal).Obj()
	}
	cache := New(utiltesting.NewFakeClient(), WithFairSharing(true), withHistoricalBorrowing(cfg))
	cache.hb.clock = testingclock.NewFakeClock(hbBaseTime)
	cache.AddOrUpdateResourceFlavor(log, utiltestingapi.MakeResourceFlavor("default").Obj())
	if err := cache.AddOrUpdateCohort(utiltestingapi.MakeCohort("cohort").ResourceGroup(gpuQuotas("8")).Obj()); err != nil {
		t.Fatalf("AddOrUpdateCohort: %v", err)
	}
	cq := utiltestingapi.MakeClusterQueue("cq").ResourceGroup(gpuQuotas("0")).Cohort("cohort").Obj()
	if err := cache.AddClusterQueue(ctx, cq); err != nil {
		t.Fatalf("AddClusterQueue: %v", err)
	}
	return cache
}

func newTwoFlavorCache(t *testing.T) *Cache {
	t.Helper()
	features.SetFeatureGateDuringTest(t, features.HistoricalBorrowingFairSharing, true)

	ctx, log := utiltesting.ContextWithLog(t)
	cq := utiltestingapi.MakeClusterQueue("cq").
		ResourceGroup(
			*utiltestingapi.MakeFlavorQuotas("f1").Resource(corev1.ResourceCPU, "10").Obj(),
			*utiltestingapi.MakeFlavorQuotas("f2").Resource(corev1.ResourceCPU, "10").Obj(),
		).
		Cohort("cohort").
		Obj()
	cohort := utiltestingapi.MakeCohort("cohort").
		ResourceGroup(
			*utiltestingapi.MakeFlavorQuotas("f1").Resource(corev1.ResourceCPU, "20").Obj(),
			*utiltestingapi.MakeFlavorQuotas("f2").Resource(corev1.ResourceCPU, "20").Obj(),
		).
		Obj()

	cache := New(utiltesting.NewFakeClient(), WithFairSharing(true), withHistoricalBorrowing(historicalBorrowingCfg()))
	cache.hb.clock = testingclock.NewFakeClock(hbBaseTime)
	cache.AddOrUpdateResourceFlavor(log, utiltestingapi.MakeResourceFlavor("f1").Obj())
	cache.AddOrUpdateResourceFlavor(log, utiltestingapi.MakeResourceFlavor("f2").Obj())
	if err := cache.AddOrUpdateCohort(cohort); err != nil {
		t.Fatalf("AddOrUpdateCohort: %v", err)
	}
	if err := cache.AddClusterQueue(ctx, cq); err != nil {
		t.Fatalf("AddClusterQueue: %v", err)
	}
	return cache
}

func seedCPUHistoryK(rn *resourceNode, amount resources.Amount, k float64) {
	ensureHistoricalBorrowingMap(rn)
	rn.HistoricalBorrowing[corev1.ResourceCPU] = amountFloat64(amount)
	rn.BorrowingHistoryWeight = k
}

func seedCPUHistory(rn *resourceNode, amount resources.Amount) {
	seedCPUHistoryK(rn, amount, defaultBorrowingHistoryWeight)
}

func rememberCPUBorrowing(cache *Cache, name kueue.ClusterQueueReference) *clusterQueue {
	cq := cache.hm.ClusterQueue(name)
	addUsage(cq, cpuFR, cpuCores(10))
	sampleCQAfter(cache, name, halfLife)
	removeUsage(cq, cpuFR, cpuCores(10))
	return cq
}

func assertRanksWorse(t *testing.T, worse, better DRS) {
	t.Helper()
	if CompareDRS(worse, better) <= 0 {
		t.Fatalf("expected worse node to rank higher for preemption: CompareDRS=%d", CompareDRS(worse, better))
	}
	if better.PreciseWeightedShare() >= worse.PreciseWeightedShare() {
		t.Fatalf("expected better node to have the smaller share: better=%v worse=%v",
			better.PreciseWeightedShare(), worse.PreciseWeightedShare())
	}
}
