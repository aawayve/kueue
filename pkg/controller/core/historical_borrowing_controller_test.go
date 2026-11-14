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

	"github.com/google/go-cmp/cmp"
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
	qcache "sigs.k8s.io/kueue/pkg/cache/queue"
	schdcache "sigs.k8s.io/kueue/pkg/cache/scheduler"
	"sigs.k8s.io/kueue/pkg/controller/core/indexer"
	"sigs.k8s.io/kueue/pkg/features"
	preemptexpectations "sigs.k8s.io/kueue/pkg/scheduler/preemption/expectations"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
)

const (
	hbInterval = time.Minute
	hbHalfLife = time.Hour
)

var errHBWriteFailed = errors.New("status patch failed")

func hbFairSharingCfg() *configapi.FairSharing {
	return &configapi.FairSharing{
		Strategy: configapi.DRSStrategyHistoricalBorrowing,
		HistoricalBorrowing: &configapi.HistoricalBorrowingConfig{
			BorrowingHalfLifeTime:     metav1.Duration{Duration: hbHalfLife},
			BorrowingSamplingInterval: metav1.Duration{Duration: hbInterval},
		},
	}
}

func hbStatus(cpuCores string, lastUpdate time.Time) *kueue.FairSharingStatus {
	return &kueue.FairSharingStatus{
		HistoricalBorrowingStatus: &kueue.HistoricalBorrowingStatus{
			BorrowedResources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpuCores)},
			LastUpdate:        metav1.NewTime(lastUpdate),
		},
	}
}

func electedChan() <-chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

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

func cohortWithCPU(nominal string, flavors ...string) *kueue.Cohort {
	return utiltestingapi.MakeCohort("cohort").ResourceGroup(cpuFlavorQuotas(nominal, flavors...)...).Obj()
}

func cqWithCPU(name, nominal string, flavors ...string) *utiltestingapi.ClusterQueueWrapper {
	return utiltestingapi.MakeClusterQueue(name).ResourceGroup(cpuFlavorQuotas(nominal, flavors...)...).Cohort("cohort")
}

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
	opts := []schdcache.Option{schdcache.WithFairSharing(true)}
	if active {
		features.SetFeatureGateDuringTest(t, features.HistoricalBorrowingFairSharing, true)
		opts = append(opts, schdcache.HistoricalBorrowingOption(hbFairSharingCfg()))
	}
	cache := schdcache.New(cl, opts...)
	if err := cache.AddOrUpdateCohort(cohort); err != nil {
		t.Fatalf("AddOrUpdateCohort: %v", err)
	}
	if err := cache.AddClusterQueue(ctx, cq); err != nil {
		t.Fatalf("AddClusterQueue: %v", err)
	}
	r := newHistoricalBorrowingCQReconciler(cl, cache, electedChan(), nil)
	r.clock = clk
	return r, cl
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

func TestHistoricalBorrowingControllerReconcile(t *testing.T) {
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
		"inactive strategy is a no-op":        {active: false, wantResult: reconcile.Result{}, wantNilStatus: true},
		"missing object returns empty result": {active: true, reqName: "absent", wantResult: reconcile.Result{}, wantNilStatus: true},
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
		"sub-second clock is truncated to whole second": {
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
		"fully decayed status is cleared": {active: true, initialCPU: "1u", elapsed: hbHalfLife, wantResult: reconcile.Result{RequeueAfter: hbInterval}, wantNilStatus: true},
		"node not in cache preserves persisted status": {
			active:        true,
			uncached:      true,
			initialCPU:    "5",
			elapsed:       hbInterval,
			wantResult:    reconcile.Result{RequeueAfter: hbInterval},
			wantUnchanged: true,
		},
		"future LastUpdate is clamped and unchanged": {active: true, initialCPU: "5", elapsed: -time.Hour, wantResult: reconcile.Result{RequeueAfter: hbInterval}, wantUnchanged: true},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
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
				cache := schdcache.New(cl, schdcache.WithFairSharing(true), schdcache.HistoricalBorrowingOption(hbFairSharingCfg()))
				r = newHistoricalBorrowingCQReconciler(cl, cache, electedChan(), nil)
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
			if diff := cmp.Diff(tc.wantResult, res); diff != "" {
				t.Fatalf("Reconcile result mismatch (-want,+got):\n%s", diff)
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
			if !hb.LastUpdate.Equal(&metav1.Time{Time: now}) || len(hb.BorrowedResources) != 1 {
				t.Fatalf("unexpected persisted status = %v", hb)
			}
			if milli := hb.BorrowedResources.Cpu().MilliValue(); milli < tc.wantLoMilli || milli > tc.wantHiMilli {
				t.Fatalf("persisted cpu = %dm, want [%d,%d]", milli, tc.wantLoMilli, tc.wantHiMilli)
			}
		})
	}
}

func TestHistoricalBorrowingControllerFailedWriteDoesNotRepeatDecay(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	clk := testingclock.NewFakeClock(now)
	cq := cqWithCPU("cq", "10").Obj()
	cq.Status.FairSharing = hbStatus("5", now.Add(-hbHalfLife))
	failures := 1
	r, cl := newHBCQFixture(t, clk, cohortWithCPU("20"), cq, true, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if failures > 0 {
				failures--
				return errHBWriteFailed
			}
			return c.SubResource(subResourceName).Patch(ctx, obj, patch, opts...)
		},
	})

	ctx, _ := utiltesting.ContextWithLog(t)
	if _, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(cq)}); !errors.Is(err, errHBWriteFailed) {
		t.Fatalf("Reconcile error = %v, want %v", err, errHBWriteFailed)
	}
	clk.Step(hbInterval)
	reconcileCQ(t, r, cq)

	want := 2500 * math.Pow(0.5, hbInterval.Seconds()/hbHalfLife.Seconds())
	hb := getCQHistorical(t, cl, "cq")
	if hb == nil || math.Abs(float64(hb.BorrowedResources.Cpu().MilliValue())-want) > 1 {
		t.Fatalf("persisted cpu after a failed tick = %v, want ~%.0fm", hb, want)
	}
}

func TestHistoricalBorrowingControllerNonLeaderLoadsWithoutWriting(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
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

	ctx, _ := utiltesting.ContextWithLog(t)
	cq.Status.FairSharing = hbStatus("8", now)
	if err := cl.Status().Update(ctx, cq); err != nil {
		t.Fatalf("Update status: %v", err)
	}
	reconcileCQ(t, r, cq)

	close(elected)
	clk.Step(hbHalfLife)
	reconcileCQ(t, r, cq)
	if hb := getCQHistorical(t, cl, "cq"); hb.BorrowedResources.Cpu().MilliValue() != 4000 {
		t.Fatalf("persisted cpu after election = %v, want 4000m", hb)
	}
}

func TestHistoricalBorrowingControllerStatusChangedPredicate(t *testing.T) {
	r := newHistoricalBorrowingCQReconciler(nil, nil, electedChan(), nil)
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	base := cqWithCPU("cq", "10").Obj()
	base.Status.FairSharing = hbStatus("5", now)

	cases := map[string]struct {
		ev   event.UpdateEvent
		want bool
	}{
		"nil event object returns false": {
			ev:   event.UpdateEvent{ObjectOld: nil, ObjectNew: base},
			want: false,
		},
		"unrelated spec and weightedShare changes are filtered out": {
			ev: func() event.UpdateEvent {
				u := base.DeepCopy()
				u.Spec.CohortName = "other"
				u.Status.FairSharing.WeightedShare = 7
				return event.UpdateEvent{ObjectOld: base, ObjectNew: u}
			}(),
			want: false,
		},
		"historicalBorrowingStatus change passes": {
			ev: func() event.UpdateEvent {
				u := base.DeepCopy()
				u.Status.FairSharing = hbStatus("4", now.Add(hbInterval))
				return event.UpdateEvent{ObjectOld: base, ObjectNew: u}
			}(),
			want: true,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := r.historicalStatusChanged(tc.ev); got != tc.want {
				t.Fatalf("historicalStatusChanged = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestHistoricalBorrowingControllerEventBurstSamplesOnce(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	clk := testingclock.NewFakeClock(now)
	cq := cqWithCPU("cq", "0").Obj()
	cq.Status.FairSharing = hbStatus("0", now)
	r, cl := newHBCQFixture(t, clk, cohortWithCPU("20"), cq, true)
	ctx, log := utiltesting.ContextWithLog(t)
	r.cache.AddOrUpdateResourceFlavor(log, utiltestingapi.MakeResourceFlavor("default").Obj())
	wl := utiltestingapi.MakeWorkload("wl", "ns").
		Request(corev1.ResourceCPU, "2").
		ReserveQuotaAt(utiltestingapi.MakeAdmission("cq").
			PodSets(utiltestingapi.MakePodSetAssignment(kueue.DefaultPodSetName).
				Assignment(corev1.ResourceCPU, "default", "2").Obj()).Obj(), now).
		AdmittedAt(true, now).Obj()
	if !r.cache.AddOrUpdateWorkload(ctx, log, wl) {
		t.Fatal("Failed adding workload to cache")
	}

	for range 5 {
		reconcileCQ(t, r, cq)
	}
	clk.Step(hbInterval)
	for range 5 {
		reconcileCQ(t, r, cq)
	}

	want := 2000 * (1 - math.Pow(0.5, hbInterval.Seconds()/hbHalfLife.Seconds()))
	hb := getCQHistorical(t, cl, "cq")
	if hb == nil || math.Abs(float64(hb.BorrowedResources.Cpu().MilliValue())-want) > 1 {
		t.Fatalf("persisted cpu after burst = %v, want ~%.0fm", hb, want)
	}
}

func TestHistoricalBorrowingControllerCohortSamplesAndPersists(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	clk := testingclock.NewFakeClock(now)
	root := utiltestingapi.MakeCohort("root").ResourceGroup(cpuFlavorQuotas("40")...).Obj()
	cohort := utiltestingapi.MakeCohort("cohort").Parent("root").ResourceGroup(cpuFlavorQuotas("20")...).Obj()
	cohort.Status.FairSharing = hbStatus("5", now.Add(-hbHalfLife))

	ctx, _ := utiltesting.ContextWithLog(t)
	cl := utiltesting.NewClientBuilder().WithObjects(root, cohort).WithStatusSubresource(cohort).Build()
	features.SetFeatureGateDuringTest(t, features.HistoricalBorrowingFairSharing, true)
	cache := schdcache.New(cl, schdcache.WithFairSharing(true), schdcache.HistoricalBorrowingOption(hbFairSharingCfg()))
	_ = cache.AddOrUpdateCohort(root)
	_ = cache.AddOrUpdateCohort(cohort)
	r := newHistoricalBorrowingCohortReconciler(cl, cache, electedChan(), nil)
	r.clock = clk

	res, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(cohort)})
	if err != nil || res.RequeueAfter != hbInterval {
		t.Fatalf("Reconcile = (%+v, %v), want RequeueAfter %v", res, err, hbInterval)
	}
	got := &kueue.Cohort{}
	_ = cl.Get(ctx, client.ObjectKeyFromObject(cohort), got)
	if got.Status.FairSharing == nil || got.Status.FairSharing.HistoricalBorrowingStatus.BorrowedResources.Cpu().MilliValue() != 2500 {
		t.Fatalf("persisted cohort status = %v, want 2500m", got.Status.FairSharing)
	}
}

// TestHistoricalBorrowingCoreControllerUpdates covers the ClusterQueue and
// Cohort Update predicates/retries gated on HistoricalBorrowingActive.
func TestHistoricalBorrowingCoreControllerUpdates(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	for name, tc := range map[string]struct {
		gateEnabled bool
		want        bool
	}{
		"active gate triggers cohort filter and CQ retry": {gateEnabled: true, want: true},
		"disabled gate ignores historical status changes": {gateEnabled: false, want: false},
	} {
		t.Run(name, func(t *testing.T) {
			features.SetFeatureGateDuringTest(t, features.HistoricalBorrowingFairSharing, tc.gateEnabled)
			ctx, log := utiltesting.ContextWithLog(t)

			ns := utiltesting.MakeNamespace("ns")
			cqOld, cqNew := cqWithCPU("cq", "10").Obj(), cqWithCPU("cq", "10").Obj()
			cqOld.Status.FairSharing = hbStatus("5", now)
			cqNew.Status.FairSharing = hbStatus("4", now.Add(hbInterval))
			lq := utiltestingapi.MakeLocalQueue("lq", ns.Name).ClusterQueue("cq").Obj()
			wl := utiltestingapi.MakeWorkload("wl", ns.Name).Queue("lq").Request(corev1.ResourceCPU, "1").Obj()

			cl := utiltesting.NewClientBuilder().
				WithObjects(ns, cqOld, lq, wl).
				WithIndex(&corev1.LimitRange{}, indexer.LimitRangeHasContainerOrPodType, indexer.IndexLimitRangeHasContainerOrPodType).
				Build()
			cache := schdcache.New(cl, schdcache.WithFairSharing(true), schdcache.HistoricalBorrowingOption(hbFairSharingCfg()))
			cache.AddOrUpdateResourceFlavor(log, utiltestingapi.MakeResourceFlavor("default").Obj())
			_ = cache.AddOrUpdateCohort(cohortWithCPU("20"))
			_ = cache.AddClusterQueue(ctx, cqOld)

			qManager, requeuer := qcache.NewManagerForUnitTestsWithRequeuer(cl, cache, qcache.WithPreemptionExpectations(preemptexpectations.New()))
			qManager.AddOrUpdateCohort(ctx, cohortWithCPU("20"))
			_ = qManager.AddClusterQueue(ctx, cqOld)
			_ = qManager.AddLocalQueue(ctx, lq)
			_ = qManager.AddOrUpdateWorkload(ctx, log, wl)

			cohortRec := NewCohortReconciler(cl, cache, qManager)
			oldCh, newCh := utiltestingapi.MakeCohort("cohort").Obj(), utiltestingapi.MakeCohort("cohort").Obj()
			newCh.Status.FairSharing = hbStatus("5", now)
			if got := cohortRec.Update(event.TypedUpdateEvent[*kueue.Cohort]{ObjectOld: oldCh, ObjectNew: newCh}); got != tc.want {
				t.Fatalf("CohortReconciler.Update = %v, want %v", got, tc.want)
			}

			_ = requeuer.ProcessRequeues(ctx)
			heads := qManager.Heads(ctx)
			_ = qManager.RequeueWorkload(ctx, &heads[0].Info, qcache.RequeueReasonPreemptionNoCandidates, "")

			cqRec := NewClusterQueueReconciler(cl, qManager, cache, WithFairSharing(true))
			cqRec.Update(event.TypedUpdateEvent[*kueue.ClusterQueue]{ObjectOld: cqOld, ObjectNew: cqNew})
			if got := requeuer.ProcessRequeues(ctx) > 0; got != tc.want {
				t.Fatalf("CQ inadmissible retry = %v, want %v", got, tc.want)
			}
		})
	}
}
