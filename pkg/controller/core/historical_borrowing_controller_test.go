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

package core

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	testingclock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	configapi "sigs.k8s.io/kueue/apis/config/v1beta2"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	schdcache "sigs.k8s.io/kueue/pkg/cache/scheduler"
	"sigs.k8s.io/kueue/pkg/features"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
)

const (
	hbInterval = time.Minute
	hbHalfLife = time.Hour
)

func hbControllerCfg() *configapi.HistoricalBorrowingConfig {
	return &configapi.HistoricalBorrowingConfig{
		BorrowingHalfLifeTime:     metav1.Duration{Duration: hbHalfLife},
		BorrowingSamplingInterval: metav1.Duration{Duration: hbInterval},
	}
}

// hbStatus builds a FairSharing status carrying a single cpu historical
// borrowing entry last updated lastUpdate ago.
func hbStatus(cpuCores string, lastUpdate time.Time) *kueue.FairSharingStatus {
	return &kueue.FairSharingStatus{
		HistoricalBorrowingStatus: &kueue.HistoricalBorrowingStatus{
			BorrowedResources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpuCores)},
			LastUpdate:        metav1.NewTime(lastUpdate),
		},
	}
}

// newHBCQFixture wires a cohort plus a CQ object (with its status) into a fake
// client and an active historical-borrowing cache, returning a reconciler
// driven by clk. Optional interceptor funcs are installed on the client.
func newHBCQFixture(
	t *testing.T,
	clk *testingclock.FakeClock,
	cohort *kueue.Cohort,
	cq *kueue.ClusterQueue,
	active bool,
	funcs ...interceptor.Funcs,
) (*historicalBorrowingReconciler[*kueue.ClusterQueue], client.Client) {
	t.Helper()
	ctx, _ := utiltesting.ContextWithLog(t)
	builder := utiltesting.NewClientBuilder().WithObjects(cq).WithStatusSubresource(cq)
	for _, f := range funcs {
		builder = builder.WithInterceptorFuncs(f)
	}
	cl := builder.Build()
	cfg := hbControllerCfg()
	opts := []schdcache.Option{schdcache.WithFairSharing(true)}
	if active {
		features.SetFeatureGateDuringTest(t, features.HistoricalBorrowingFairSharing, true)
		opts = append(opts, schdcache.WithHistoricalBorrowing(cfg))
	}
	cache := schdcache.New(cl, opts...)
	if err := cache.AddOrUpdateCohort(cohort); err != nil {
		t.Fatalf("AddOrUpdateCohort: %v", err)
	}
	if err := cache.AddClusterQueue(ctx, cq); err != nil {
		t.Fatalf("AddClusterQueue: %v", err)
	}
	r := newHistoricalBorrowingCQReconciler(cl, cache, cfg, electedChan())
	r.clock = clk
	return r, cl
}

// electedChan returns a closed channel: the replica is the leader.
func electedChan() <-chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

// cpuFlavorQuotas builds one FlavorQuotas per flavor (defaulting to "default"),
// each with the given nominal cpu.
func cpuFlavorQuotas(nominal string, flavors ...string) []kueue.FlavorQuotas {
	if len(flavors) == 0 {
		flavors = []string{"default"}
	}
	fqs := make([]kueue.FlavorQuotas, 0, len(flavors))
	for _, f := range flavors {
		fqs = append(fqs, *utiltestingapi.MakeFlavorQuotas(f).Resource(corev1.ResourceCPU, nominal).Obj())
	}
	return fqs
}

// cohortWithCPU builds a cohort providing the given nominal cpu on each flavor.
func cohortWithCPU(nominal string, flavors ...string) *kueue.Cohort {
	return utiltestingapi.MakeCohort("cohort").ResourceGroup(cpuFlavorQuotas(nominal, flavors...)...).Obj()
}

// cqWithCPU builds a CQ in cohort "cohort" providing nominal cpu on each flavor.
func cqWithCPU(name, nominal string, flavors ...string) *utiltestingapi.ClusterQueueWrapper {
	return utiltestingapi.MakeClusterQueue(name).ResourceGroup(cpuFlavorQuotas(nominal, flavors...)...).Cohort("cohort")
}

func reconcileCQ(t *testing.T, r *historicalBorrowingReconciler[*kueue.ClusterQueue], cq *kueue.ClusterQueue) reconcile.Result {
	t.Helper()
	ctx, _ := utiltesting.ContextWithLog(t)
	res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(cq)})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	return res
}

func getCQHistorical(t *testing.T, cl client.Client, name string) *kueue.HistoricalBorrowingStatus {
	t.Helper()
	ctx, _ := utiltesting.ContextWithLog(t)
	got := &kueue.ClusterQueue{}
	if err := cl.Get(ctx, client.ObjectKey{Name: name}, got); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Status.FairSharing == nil {
		return nil
	}
	return got.Status.FairSharing.HistoricalBorrowingStatus
}

// TestHBControllerReconcile covers the single-reconcile outcomes: inactive
// cache, missing object, early requeue, sampling + persistence (including
// multi-flavor round-trip, downtime decay, sub-second clock truncation, and
// clearing fully-decayed status), uncached node after restart, and future
// LastUpdate clamping.
func TestHBControllerReconcile(t *testing.T) {
	cases := map[string]struct {
		active        bool
		uncached      bool
		reqName       string
		flavors       []string
		initialCPU    string
		elapsed       time.Duration
		clockOffset   time.Duration
		wantResult    reconcile.Result
		wantNilStatus bool
		wantLoMilli   int64
		wantHiMilli   int64
		wantUnchanged bool
	}{
		"inactive strategy is a no-op": {
			active:        false,
			wantResult:    reconcile.Result{},
			wantNilStatus: true,
		},
		"missing object returns empty result": {
			active:        true,
			reqName:       "absent",
			wantResult:    reconcile.Result{},
			wantNilStatus: true,
		},
		"before interval requeues for remaining wait": {
			active:        true,
			initialCPU:    "5",
			elapsed:       30 * time.Second,
			wantResult:    reconcile.Result{RequeueAfter: hbInterval - 30*time.Second},
			wantUnchanged: true,
		},
		"one interval barely decays": {
			active:      true,
			initialCPU:  "5",
			elapsed:     hbInterval,
			wantResult:  reconcile.Result{RequeueAfter: hbInterval},
			wantLoMilli: 4901,
			wantHiMilli: 5000,
		},
		"half-life downtime halves": {
			active:      true,
			initialCPU:  "5",
			elapsed:     hbHalfLife,
			wantResult:  reconcile.Result{RequeueAfter: hbInterval},
			wantLoMilli: 2500,
			wantHiMilli: 2500,
		},
		"sub-second clock is truncated to whole seconds": {
			active:      true,
			initialCPU:  "5",
			elapsed:     hbHalfLife,
			clockOffset: 500 * time.Millisecond,
			wantResult:  reconcile.Result{RequeueAfter: hbInterval},
			wantLoMilli: 2500,
			wantHiMilli: 2500,
		},
		"multi-flavor round-trip stays per-resource": {
			active:      true,
			flavors:     []string{"f1", "f2"},
			initialCPU:  "5",
			elapsed:     hbInterval,
			wantResult:  reconcile.Result{RequeueAfter: hbInterval},
			wantLoMilli: 4901,
			wantHiMilli: 5000,
		},
		"fully decayed status is cleared": {
			active:        true,
			initialCPU:    "1u",
			elapsed:       hbHalfLife,
			wantResult:    reconcile.Result{RequeueAfter: hbInterval},
			wantNilStatus: true,
		},
		"node not in cache preserves persisted status": {
			active:        true,
			uncached:      true,
			initialCPU:    "5",
			elapsed:       hbInterval,
			wantResult:    reconcile.Result{RequeueAfter: hbInterval},
			wantUnchanged: true,
		},
		"future LastUpdate is clamped and unchanged": {
			active:        true,
			initialCPU:    "5",
			elapsed:       -time.Hour,
			wantResult:    reconcile.Result{RequeueAfter: hbInterval},
			wantUnchanged: true,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			now := time.Now().Truncate(time.Second)
			clk := testingclock.NewFakeClock(now.Add(tc.clockOffset))
			cq := cqWithCPU("cq", "10", tc.flavors...).Obj()
			lastUpdate := now.Add(-tc.elapsed)
			if tc.initialCPU != "" {
				cq.Status.FairSharing = hbStatus(tc.initialCPU, lastUpdate)
			}

			var (
				r  *historicalBorrowingReconciler[*kueue.ClusterQueue]
				cl client.Client
			)
			if tc.uncached {
				cl = utiltesting.NewClientBuilder().WithObjects(cq).WithStatusSubresource(cq).Build()
				features.SetFeatureGateDuringTest(t, features.HistoricalBorrowingFairSharing, true)
				cache := schdcache.New(cl, schdcache.WithFairSharing(true), schdcache.WithHistoricalBorrowing(hbControllerCfg()))
				r = newHistoricalBorrowingCQReconciler(cl, cache, hbControllerCfg(), electedChan())
				r.clock = clk
			} else {
				r, cl = newHBCQFixture(t, clk, cohortWithCPU("20", tc.flavors...), cq, tc.active)
			}

			reqName := tc.reqName
			if reqName == "" {
				reqName = cq.Name
			}
			ctx, _ := utiltesting.ContextWithLog(t)
			res, err := r.Reconcile(ctx, reconcile.Request{Name: reqName})
			if err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if res != tc.wantResult {
				t.Fatalf("Reconcile result = %+v, want %+v", res, tc.wantResult)
			}

			hb := getCQHistorical(t, cl, "cq")
			if tc.wantNilStatus {
				if hb != nil {
					t.Fatalf("expected nil status, got %v", hb)
				}
				return
			}
			if hb == nil {
				t.Fatal("expected persisted historical borrowing status")
			}
			if tc.wantUnchanged {
				if !hb.LastUpdate.Equal(&metav1.Time{Time: lastUpdate}) {
					t.Fatalf("LastUpdate = %v, want unchanged %v", hb.LastUpdate, lastUpdate)
				}
				return
			}
			if !hb.LastUpdate.Equal(&metav1.Time{Time: now}) {
				t.Fatalf("LastUpdate = %v, want %v", hb.LastUpdate, now)
			}
			if len(hb.BorrowedResources) != 1 {
				t.Fatalf("expected single per-resource entry, got %v", hb.BorrowedResources)
			}
			if milli := hb.BorrowedResources.Cpu().MilliValue(); milli < tc.wantLoMilli || milli > tc.wantHiMilli {
				t.Fatalf("persisted cpu = %dm, want [%d,%d]", milli, tc.wantLoMilli, tc.wantHiMilli)
			}
		})
	}
}

// TestHBControllerFailedWriteDoesNotRepeatDecay verifies that a failed status
// write does not make the next tick re-apply the elapsed time the in-memory EMA
// already absorbed: the next tick decays only for the time since that sample,
// not again from the stale persisted LastUpdate.
func TestHBControllerFailedWriteDoesNotRepeatDecay(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	clk := testingclock.NewFakeClock(now)
	cq := cqWithCPU("cq", "10").Obj()
	cq.Status.FairSharing = hbStatus("5", now.Add(-hbHalfLife))
	failures := 1
	r, cl := newHBCQFixture(t, clk, cohortWithCPU("20"), cq, true, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if failures > 0 {
				failures--
				return errors.New("write failed")
			}
			return c.SubResource(subResourceName).Patch(ctx, obj, patch, opts...)
		},
	})

	// 5000m decays to 2500m in memory; the write fails.
	ctx, _ := utiltesting.ContextWithLog(t)
	if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(cq)}); err == nil {
		t.Fatal("expected the failed write to be returned")
	}
	clk.Step(hbInterval)
	reconcileCQ(t, r, cq)

	want := 2500 * math.Pow(0.5, hbInterval.Seconds()/hbHalfLife.Seconds())
	hb := getCQHistorical(t, cl, "cq")
	if hb == nil || math.Abs(float64(hb.BorrowedResources.Cpu().MilliValue())-want) > 1 {
		t.Fatalf("persisted cpu after a failed tick = %v, want ~%.0fm", hb, want)
	}
}

// TestHBControllerNonLeaderLoadsWithoutWriting verifies a non-leader replica
// never writes, but follows newer status written by the leader, so that it
// resumes from the leader's last write once elected.
func TestHBControllerNonLeaderLoadsWithoutWriting(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	clk := testingclock.NewFakeClock(now)
	cq := cqWithCPU("cq", "10").Obj()
	cq.Status.FairSharing = hbStatus("5", now.Add(-hbHalfLife))
	r, cl := newHBCQFixture(t, clk, cohortWithCPU("20"), cq, true)
	elected := make(chan struct{})
	r.elected = elected

	if res := reconcileCQ(t, r, cq); res.RequeueAfter != hbInterval {
		t.Fatalf("non-leader requeue = %v, want %v", res.RequeueAfter, hbInterval)
	}
	if hb := getCQHistorical(t, cl, "cq"); hb.BorrowedResources.Cpu().MilliValue() != 5000 {
		t.Fatalf("non-leader wrote status: %v", hb)
	}

	// The leader writes 8 cores now; this replica loads it.
	ctx, _ := utiltesting.ContextWithLog(t)
	cq.Status.FairSharing = hbStatus("8", now)
	if err := cl.Status().Update(ctx, cq); err != nil {
		t.Fatalf("Update status: %v", err)
	}
	reconcileCQ(t, r, cq)

	// Elected a half-life later, it decays the loaded 8 cores, not the old 5.
	close(elected)
	clk.Step(hbHalfLife)
	reconcileCQ(t, r, cq)
	if hb := getCQHistorical(t, cl, "cq"); hb.BorrowedResources.Cpu().MilliValue() != 4000 {
		t.Fatalf("persisted cpu after election = %v, want 4000m", hb)
	}
}

// TestHBControllerStatusChangedPredicate verifies only changes to the
// historical borrowing status pass the update filter.
func TestHBControllerStatusChangedPredicate(t *testing.T) {
	r := newHistoricalBorrowingCQReconciler(nil, nil, hbControllerCfg(), electedChan())
	now := time.Now()
	base := cqWithCPU("cq", "10").Obj()
	base.Status.FairSharing = hbStatus("5", now)

	cases := map[string]struct {
		mutate func(*kueue.ClusterQueue)
		want   bool
	}{
		"unrelated spec and weightedShare changes are filtered out": {
			mutate: func(cq *kueue.ClusterQueue) {
				cq.Spec.CohortName = "other"
				cq.Status.FairSharing.WeightedShare = 7
			},
			want: false,
		},
		"historicalBorrowingStatus change passes": {
			mutate: func(cq *kueue.ClusterQueue) {
				cq.Status.FairSharing = hbStatus("4", now.Add(hbInterval))
			},
			want: true,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			updated := base.DeepCopy()
			tc.mutate(updated)
			if got := r.historicalStatusChanged(event.UpdateEvent{ObjectOld: base, ObjectNew: updated}); got != tc.want {
				t.Fatalf("historicalStatusChanged = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestHBControllerEventBurstSamplesOnce verifies a borrowing CQ samples once
// per interval, however many events trigger a reconcile in between.
func TestHBControllerEventBurstSamplesOnce(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	clk := testingclock.NewFakeClock(now)
	cq := cqWithCPU("cq", "0").Obj()
	// A saved status without borrowing starts the sampling clock at now.
	cq.Status.FairSharing = hbStatus("0", now)
	r, cl := newHBCQFixture(t, clk, cohortWithCPU("20"), cq, true)
	ctx, log := utiltesting.ContextWithLog(t)
	r.cache.AddOrUpdateResourceFlavor(log, utiltestingapi.MakeResourceFlavor("default").Obj())
	wl := utiltestingapi.MakeWorkload("wl", "ns").
		Request(corev1.ResourceCPU, "2").
		ReserveQuotaAt(utiltestingapi.MakeAdmission("cq").
			PodSets(utiltestingapi.MakePodSetAssignment(kueue.DefaultPodSetName).
				Assignment(corev1.ResourceCPU, "default", "2").
				Obj()).
			Obj(), now).
		AdmittedAt(true, now).
		Obj()
	if !r.cache.AddOrUpdateWorkload(ctx, log, wl) {
		t.Fatal("Failed adding workload to cache")
	}

	for range 5 {
		reconcileCQ(t, r, cq)
	}
	if hb := getCQHistorical(t, cl, "cq"); !hb.LastUpdate.Equal(&metav1.Time{Time: now}) {
		t.Fatalf("expected no sample before the first interval, got %v", hb)
	}
	clk.Step(hbInterval)
	for range 5 {
		reconcileCQ(t, r, cq)
	}

	want := 2000 * (1 - math.Pow(0.5, hbInterval.Seconds()/hbHalfLife.Seconds()))
	hb := getCQHistorical(t, cl, "cq")
	if hb == nil || math.Abs(float64(hb.BorrowedResources.Cpu().MilliValue())-want) > 1 {
		t.Fatalf("persisted cpu after a burst of reconciles = %v, want ~%.0fm (one sample)", hb, want)
	}
}

func TestHBControllerCohortSamplesAndPersists(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	clk := testingclock.NewFakeClock(now)
	cohort := cohortWithCPU("20")
	cohort.Status.FairSharing = hbStatus("5", now.Add(-hbHalfLife))

	ctx, _ := utiltesting.ContextWithLog(t)
	cl := utiltesting.NewClientBuilder().WithObjects(cohort).WithStatusSubresource(cohort).Build()
	features.SetFeatureGateDuringTest(t, features.HistoricalBorrowingFairSharing, true)
	cfg := hbControllerCfg()
	cache := schdcache.New(cl, schdcache.WithFairSharing(true), schdcache.WithHistoricalBorrowing(cfg))
	if err := cache.AddOrUpdateCohort(cohort); err != nil {
		t.Fatalf("AddOrUpdateCohort: %v", err)
	}
	r := newHistoricalBorrowingCohortReconciler(cl, cache, cfg, electedChan())
	r.clock = clk

	res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(cohort)})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if res.RequeueAfter != hbInterval {
		t.Fatalf("expected requeue after %v, got %v", hbInterval, res.RequeueAfter)
	}
	got := &kueue.Cohort{}
	if err := cl.Get(ctx, client.ObjectKeyFromObject(cohort), got); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Status.FairSharing == nil || got.Status.FairSharing.HistoricalBorrowingStatus == nil {
		t.Fatal("expected persisted cohort historical borrowing status")
	}
	if milli := got.Status.FairSharing.HistoricalBorrowingStatus.BorrowedResources.Cpu().MilliValue(); milli != 2500 {
		t.Fatalf("expected cohort decay 5000m -> 2500m, got %dm", milli)
	}
}
