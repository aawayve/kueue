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

package fairsharing

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	config "sigs.k8s.io/kueue/apis/config/v1beta2"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/metrics"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	testingmetrics "sigs.k8s.io/kueue/pkg/util/testing/metrics"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
	"sigs.k8s.io/kueue/test/util/behavioral"
	"sigs.k8s.io/kueue/test/util/behavioral/integration"
)

// hbFairSharing builds a HistoricalBorrowing FairSharing config. An optional k
// (BorrowingHistoryWeight) may be passed; when omitted it is left unset and
// defaults to 1, matching the production default.
func hbFairSharing(samplingInterval, halfLife time.Duration, k ...string) *config.FairSharing {
	hb := &config.HistoricalBorrowingConfig{
		BorrowingSamplingInterval: metav1.Duration{Duration: samplingInterval},
		BorrowingHalfLifeTime:     metav1.Duration{Duration: halfLife},
	}
	if len(k) > 0 {
		hb.BorrowingHistoryWeight = new(resource.MustParse(k[0]))
	}
	return &config.FairSharing{
		PreemptionStrategies: []config.PreemptionStrategy{
			config.LessThanOrEqualToFinalShare,
			config.LessThanInitialShare,
		},
		Strategy:            config.DRSStrategyHistoricalBorrowing,
		HistoricalBorrowing: hb,
	}
}

var _ = ginkgo.Describe("Scheduler Historical Borrowing Fair Sharing", ginkgo.Label("feature:fairsharing"), func() {
	var (
		defaultFlavor *kueue.ResourceFlavor
		ns            *corev1.Namespace
		cohorts       []*kueue.Cohort
		cqs           []*kueue.ClusterQueue
		lqs           []*kueue.LocalQueue
		wls           []*kueue.Workload
	)

	createFlavor := func() {
		defaultFlavor = utiltestingapi.MakeResourceFlavor("default").Obj()
		behavioral.MustCreate(ctx, k8sClient, defaultFlavor)
	}

	// startHB enables the feature gate and starts a manager configured for the
	// HistoricalBorrowing strategy. The gate must be set before the manager
	// starts because the cache only registers the sampling controllers while
	// HistoricalBorrowingActive() is true. It is safe to call twice in one spec
	// (stop then start) to simulate a controller restart; the flavor is created
	// separately so the restart does not recreate it.
	startHB := func(fs *config.FairSharing) {
		features.SetFeatureGateDuringTest(ginkgo.GinkgoTB(), features.HistoricalBorrowingFairSharing, true)
		fwk.StartManager(ctx, cfg, managerAndSchedulerSetupWithFairSharing(fs, nil))
	}

	createCohort := func(c *kueue.Cohort) *kueue.Cohort {
		behavioral.MustCreate(ctx, k8sClient, c)
		cohorts = append(cohorts, c)
		return c
	}

	createQueue := func(cq *kueue.ClusterQueue) *kueue.ClusterQueue {
		behavioral.MustCreate(ctx, k8sClient, cq)
		behavioral.ExpectClusterQueuesToBeActive(ctx, k8sClient, cq)
		cqs = append(cqs, cq)

		lq := utiltestingapi.MakeLocalQueue(cq.Name, ns.Name).ClusterQueue(cq.Name).Obj()
		behavioral.MustCreate(ctx, k8sClient, lq)
		behavioral.ExpectLocalQueuesToBeActive(ctx, k8sClient, lq)
		lqs = append(lqs, lq)
		return cq
	}

	// cpuQueue builds a single-flavor ("default") cpu ClusterQueue wrapper, so
	// callers can append options (e.g. Preemption) before passing it to
	// createQueue.
	cpuQueue := func(name string, cohort kueue.CohortReference, nominal string) *utiltestingapi.ClusterQueueWrapper {
		return utiltestingapi.MakeClusterQueue(name).
			Cohort(cohort).
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, nominal).Obj())
	}

	createWorkloads := func(queue string, count int, cpu string) {
		for range count {
			wl := utiltestingapi.MakeWorkloadWithGeneratedName("hb-", ns.Name).
				Queue(kueue.LocalQueueName(queue)).
				Request(corev1.ResourceCPU, cpu).Obj()
			wls = append(wls, wl)
			behavioral.MustCreate(ctx, k8sClient, wl)
		}
	}

	expectReserving := func(cqName string, n int32) {
		ginkgo.GinkgoHelper()
		gomega.Eventually(func(g gomega.Gomega) {
			cq := &kueue.ClusterQueue{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: cqName}, cq)).To(gomega.Succeed())
			g.Expect(cq.Status.ReservingWorkloads).To(gomega.Equal(n))
		}, behavioral.Timeout, behavioral.Interval).Should(gomega.Succeed())
	}

	expectPending := func(cqName string, n int32) {
		ginkgo.GinkgoHelper()
		gomega.Eventually(func(g gomega.Gomega) {
			cq := &kueue.ClusterQueue{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: cqName}, cq)).To(gomega.Succeed())
			g.Expect(cq.Status.PendingWorkloads).To(gomega.Equal(n))
		}, behavioral.Timeout, behavioral.Interval).Should(gomega.Succeed())
	}

	// queueBehindLender lets lender borrow all 6 cpu of cohort capacity, then
	// queues 3 one-cpu workloads on each contender. Freeing lender capacity one
	// cpu at a time afterwards makes the contenders compete for each slot, so
	// the scheduler orders them by fair share rather than by arrival.
	queueBehindLender := func(lender *kueue.ClusterQueue, contenders ...string) {
		ginkgo.GinkgoHelper()
		createWorkloads(lender.Name, 6, "1")
		expectReserving(lender.Name, 6)
		for _, cq := range contenders {
			createWorkloads(cq, 3, "1")
			expectPending(cq, 3)
		}
	}

	// expectHistoryOrder frees lender cpu one at a time and expects the slots to
	// go to idle, remembered, idle, idle. History ranks remembered behind idle,
	// but it does not count as borrowing, so remembered's first workload, within
	// its nominal quota, goes ahead of idle's borrowing ones.
	expectHistoryOrder := func(lender *kueue.ClusterQueue, idle, remembered string) {
		ginkgo.GinkgoHelper()
		for _, want := range []struct{ idle, remembered int32 }{{1, 0}, {1, 1}, {2, 1}, {3, 1}} {
			integration.FinishRunningWorkloadsInCQ(ctx, k8sClient, lender, 1)
			expectReserving(idle, want.idle)
			expectReserving(remembered, want.remembered)
		}
	}

	// fairSharingStatus returns a pointer to the FairSharingStatus field on a
	// ClusterQueue or Cohort so the status helpers below work on both kinds.
	fairSharingStatus := func(obj client.Object) **kueue.FairSharingStatus {
		switch o := obj.(type) {
		case *kueue.ClusterQueue:
			return &o.Status.FairSharing
		case *kueue.Cohort:
			return &o.Status.FairSharing
		default:
			ginkgo.Fail("unexpected object type")
			return nil
		}
	}

	// borrowedCPU returns the persisted cpu historical borrowing from a
	// ClusterQueue or Cohort, or the zero Quantity when no history is recorded.
	borrowedCPU := func(g gomega.Gomega, obj client.Object) resource.Quantity {
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(gomega.Succeed())
		fs := *fairSharingStatus(obj)
		if fs == nil || fs.HistoricalBorrowingStatus == nil {
			return resource.Quantity{}
		}
		return fs.HistoricalBorrowingStatus.BorrowedResources[corev1.ResourceCPU]
	}

	// seedBorrowedCPU writes a persisted historical borrowing status with a
	// known cpu value and lastUpdate onto a ClusterQueue or Cohort; pairing a
	// past lastUpdate with a restart drives the seed-then-decay path.
	seedBorrowedCPU := func(obj client.Object, cpu string, lastUpdate time.Time) {
		ginkgo.GinkgoHelper()
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(gomega.Succeed())
		fs := fairSharingStatus(obj)
		if *fs == nil {
			*fs = &kueue.FairSharingStatus{}
		}
		(*fs).HistoricalBorrowingStatus = &kueue.HistoricalBorrowingStatus{
			BorrowedResources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu)},
			LastUpdate:        metav1.NewTime(lastUpdate),
		}
		gomega.Expect(k8sClient.Status().Update(ctx, obj)).To(gomega.Succeed())
	}

	// clearBorrowedCPU wipes a ClusterQueue's persisted historical borrowing, so
	// that a restart re-seeds it via the no-status (seed-from-zero) path.
	clearBorrowedCPU := func(obj client.Object) {
		ginkgo.GinkgoHelper()
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), obj)).To(gomega.Succeed())
		fs := fairSharingStatus(obj)
		if *fs == nil {
			return
		}
		(*fs).HistoricalBorrowingStatus = nil
		gomega.Expect(k8sClient.Status().Update(ctx, obj)).To(gomega.Succeed())
	}

	// eventuallyBorrowedCPU asserts on the persisted historical borrowing for a
	// ClusterQueue or Cohort until the check passes within the spec timeout.
	eventuallyBorrowedCPU := func(obj client.Object, check func(g gomega.Gomega, borrowed resource.Quantity)) {
		ginkgo.GinkgoHelper()
		gomega.Eventually(func(g gomega.Gomega) {
			check(g, borrowedCPU(g, obj))
		}, behavioral.Timeout, behavioral.Interval).Should(gomega.Succeed())
	}

	// seedAndRestart pins a known remembered-borrowing value on a ClusterQueue
	// or Cohort (backdated by two sampling intervals so whole-second LastUpdate
	// truncation still leaves at least one full interval elapsed) and restarts
	// the manager with a fresh cache, exercising the seed-from-status path.
	seedAndRestart := func(obj client.Object, cpu string, fs *config.FairSharing) {
		ginkgo.GinkgoHelper()
		fwk.StopManager(ctx)
		seedBorrowedCPU(obj, cpu, time.Now().Add(-2*fs.HistoricalBorrowing.BorrowingSamplingInterval.Duration))
		startHB(fs)
		eventuallyBorrowedCPU(obj, func(g gomega.Gomega, borrowed resource.Quantity) {
			g.Expect(borrowed.Cmp(resource.MustParse("1"))).To(gomega.Equal(1))
		})
	}

	ginkgo.BeforeEach(func() {
		cohorts = nil
		cqs = nil
		lqs = nil
		wls = nil
		defaultFlavor = nil
		ns = behavioral.CreateNamespaceFromPrefixWithLog(ctx, k8sClient, "hb-")
	})

	ginkgo.AfterEach(func() {
		for _, wl := range wls {
			behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, wl, true)
		}
		for _, lq := range lqs {
			behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, lq, true)
		}
		gomega.Expect(behavioral.DeleteNamespace(ctx, k8sClient, ns)).To(gomega.Succeed())
		for _, cq := range cqs {
			behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, cq, true)
		}
		for _, cohort := range cohorts {
			behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, cohort, true)
		}
		if defaultFlavor != nil {
			behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, defaultFlavor, true)
		}
		fwk.StopManager(ctx)
		for _, cq := range cqs {
			metrics.ClearClusterQueueMetrics(kueue.ClusterQueueReference(cq.Name))
			metrics.ClearClusterQueueResourceMetrics(cq.Name)
		}
		for _, cohort := range cohorts {
			metrics.ClearCohortMetrics(kueue.CohortReference(cohort.Name))
		}
	})

	ginkgo.It("records historical borrowing on the ClusterQueue and Cohort status", func() {
		// half-life == sampling interval (alpha 0.5) so the EMA builds within the
		// spec timeout from live sampling rather than warming up slowly.
		startHB(hbFairSharing(time.Second, time.Second))
		createFlavor()

		// root lends 8 cpu; ch1 has no quota of its own, so a borrowing CQ under
		// ch1 forces ch1 to borrow from root, exercising cohort-level history.
		createCohort(utiltestingapi.MakeCohort("root").
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "8").Obj()).
			Obj())
		createCohort(utiltestingapi.MakeCohort("ch1").Parent("root").Obj())
		createQueue(cpuQueue("a", "ch1", "1").Obj())

		ginkgo.By("Saturating a so it borrows 5 cpu from the cohort")
		createWorkloads("a", 6, "1")
		expectReserving("a", 6)

		ginkgo.By("Expecting the ClusterQueue history to be sampled, persisted, and reported as a metric")
		gomega.Eventually(func(g gomega.Gomega) {
			cq := &kueue.ClusterQueue{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "a"}, cq)).To(gomega.Succeed())
			g.Expect(cq.Status.FairSharing).ToNot(gomega.BeNil())
			g.Expect(cq.Status.FairSharing.HistoricalBorrowingStatus).ToNot(gomega.BeNil())
			g.Expect(cq.Status.FairSharing.HistoricalBorrowingStatus.BorrowedResources).To(gomega.HaveKey(corev1.ResourceCPU))
			g.Expect(cq.Status.FairSharing.HistoricalBorrowingStatus.LastUpdate.IsZero()).To(gomega.BeFalse())
			dps := testingmetrics.CollectFilteredGaugeVec(metrics.ClusterQueueHistoricalBorrowing, map[string]string{
				"cluster_queue": "a",
				"resource":      string(corev1.ResourceCPU),
			})
			g.Expect(dps).To(gomega.HaveLen(1))
			g.Expect(dps[0].Value).To(gomega.BeNumerically(">", 0))
		}, behavioral.Timeout, behavioral.Interval).Should(gomega.Succeed())

		ginkgo.By("Expecting the Cohort history to be sampled, persisted, and reported as a metric")
		gomega.Eventually(func(g gomega.Gomega) {
			cohort := &kueue.Cohort{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "ch1"}, cohort)).To(gomega.Succeed())
			g.Expect(cohort.Status.FairSharing).ToNot(gomega.BeNil())
			g.Expect(cohort.Status.FairSharing.HistoricalBorrowingStatus).ToNot(gomega.BeNil())
			g.Expect(cohort.Status.FairSharing.HistoricalBorrowingStatus.BorrowedResources).To(gomega.HaveKey(corev1.ResourceCPU))
			dps := testingmetrics.CollectFilteredGaugeVec(metrics.CohortHistoricalBorrowing, map[string]string{
				"cohort":   "ch1",
				"resource": string(corev1.ResourceCPU),
			})
			g.Expect(dps).To(gomega.HaveLen(1))
			g.Expect(dps[0].Value).To(gomega.BeNumerically(">", 0))
		}, behavioral.Timeout, behavioral.Interval).Should(gomega.Succeed())
	})

	ginkgo.It("penalizes a remembered borrower in admission order", func() {
		startHB(hbFairSharing(time.Second, time.Hour))
		createFlavor()

		cqA := createQueue(cpuQueue("a", "all", "1").Obj())
		createQueue(cpuQueue("b", "all", "1").Obj())
		lender := createQueue(cpuQueue("lender", "all", "4").Obj())

		// The long half-life keeps a's seeded memory effectively constant for
		// the spec.
		ginkgo.By("Seeding a with remembered borrowing and restarting the manager")
		seedAndRestart(cqA, "5", hbFairSharing(time.Second, time.Hour))

		ginkgo.By("Queueing equal demand on a and b while lender holds all capacity")
		queueBehindLender(lender, "b", "a")

		ginkgo.By("Freeing 4 cpu one at a time; b wins every slot but a's within-nominal one")
		expectHistoryOrder(lender, "b", "a")
	})

	ginkgo.It("penalizes a remembered borrowing cohort in admission order", func() {
		// Cohort analogue of the ClusterQueue ordering spec: the seeded history
		// lives on a child cohort (ch-a), so its inflated dominant resource share
		// must rank ch-a's member CQ behind the idle sibling cohort's CQ.
		startHB(hbFairSharing(time.Second, time.Hour))
		createFlavor()

		// root's lendable pool is the sum of member nominal quotas (lender 4 +
		// cq-a 1 + cq-b 1 = 6). ch-a and ch-b own no quota, so any over-nominal
		// usage by their member CQ makes the cohort borrow.
		createCohort(utiltestingapi.MakeCohort("root").Obj())
		chA := createCohort(utiltestingapi.MakeCohort("ch-a").Parent("root").Obj())
		createCohort(utiltestingapi.MakeCohort("ch-b").Parent("root").Obj())
		createQueue(cpuQueue("cq-a", "ch-a", "1").Obj())
		createQueue(cpuQueue("cq-b", "ch-b", "1").Obj())
		lender := createQueue(cpuQueue("lender", "root", "4").Obj())

		ginkgo.By("Seeding ch-a with remembered borrowing and restarting the manager")
		seedAndRestart(chA, "5", hbFairSharing(time.Second, time.Hour))

		ginkgo.By("Queueing equal demand on cq-a and cq-b while lender holds all capacity")
		queueBehindLender(lender, "cq-b", "cq-a")

		ginkgo.By("Freeing 4 cpu one at a time; cq-b wins every slot but cq-a's within-nominal one")
		expectHistoryOrder(lender, "cq-b", "cq-a")
	})

	ginkgo.It("does not penalize a remembered borrower when borrowingHistoryWeight is zero", func() {
		// k=0 disables the historical contribution to the DRS score, validating
		// the new knob end to end (config -> cache -> snapshot). Contrast with the
		// k>0 spec above, where the remembered borrower a ranks behind b.
		startHB(hbFairSharing(time.Second, time.Hour, "0"))
		createFlavor()

		cqA := createQueue(cpuQueue("a", "all", "1").Obj())
		createQueue(cpuQueue("b", "all", "1").Obj())
		lender := createQueue(cpuQueue("lender", "all", "4").Obj())

		ginkgo.By("Seeding a with remembered borrowing and restarting the manager")
		seedAndRestart(cqA, "5", hbFairSharing(time.Second, time.Hour, "0"))
		gomega.Eventually(func(g gomega.Gomega) {
			dps := testingmetrics.CollectFilteredGaugeVec(metrics.ClusterQueueHistoricalBorrowing, map[string]string{
				"cluster_queue": "a",
				"resource":      string(corev1.ResourceCPU),
			})
			g.Expect(dps).To(gomega.HaveLen(1))
			g.Expect(dps[0].Value).To(gomega.BeNumerically(">", 1))
		}, behavioral.Timeout, behavioral.Interval).Should(gomega.Succeed())

		ginkgo.By("Queueing equal demand on a and b while lender holds all capacity")
		queueBehindLender(lender, "b", "a")

		ginkgo.By("Freeing 2 cpu; with k=0 a and b split it equally")
		integration.FinishRunningWorkloadsInCQ(ctx, k8sClient, lender, 2)
		expectReserving("a", 1)
		expectReserving("b", 1)
	})

	ginkgo.It("seeds a fresh borrower's history from zero rather than its current borrowing", func() {
		// Long half-life so the EMA warms up slowly and observably from zero. A
		// fresh node (no saved status) seeded from its current borrowing would
		// jump to ~5 cpu; seeding from zero keeps the recorded history far below.
		startHB(hbFairSharing(time.Second, 10*time.Minute))
		createFlavor()

		cqA := createQueue(cpuQueue("a", "all", "1").Obj())
		createQueue(cpuQueue("lender", "all", "5").Obj())

		ginkgo.By("a borrows 5 cpu and persists some history")
		createWorkloads("a", 6, "1")
		expectReserving("a", 6)
		eventuallyBorrowedCPU(cqA, func(g gomega.Gomega, borrowed resource.Quantity) {
			g.Expect(borrowed.CmpInt64(0)).To(gomega.Equal(1))
		})

		// Clear the saved status while a keeps borrowing, then restart so the
		// fresh cache re-seeds a (no status) while it actively borrows 5 cpu.
		ginkgo.By("Clearing the saved status and restarting while a still borrows")
		fwk.StopManager(ctx)
		clearBorrowedCPU(cqA)
		startHB(hbFairSharing(time.Second, 10*time.Minute))
		expectReserving("a", 6)

		ginkgo.By("Expecting history to warm up from zero, staying well below current borrowing")
		eventuallyBorrowedCPU(cqA, func(g gomega.Gomega, borrowed resource.Quantity) {
			// Recorded (> 0) but far below the current 5 cpu (< 1): warmed up from
			// zero, not seeded from current borrowing.
			g.Expect(borrowed.CmpInt64(0)).To(gomega.Equal(1))
			g.Expect(borrowed.Cmp(resource.MustParse("1"))).To(gomega.Equal(-1))
		})
	})

	ginkgo.It("does not record or apply history when the strategy is Borrowing", func() {
		// Default FairSharing (Borrowing strategy) and feature gate left off: the
		// sampling controllers must not run, no history must be written, and any
		// pre-existing saved history must be ignored in admission ordering.
		fwk.StartManager(ctx, cfg, managerAndSchedulerSetup(nil))
		createFlavor()

		cqA := createQueue(cpuQueue("a", "all", "1").Obj())
		createQueue(cpuQueue("b", "all", "1").Obj())
		lender := createQueue(cpuQueue("lender", "all", "4").Obj())

		ginkgo.By("a borrows, but no historical borrowing status or metric is written")
		createWorkloads("a", 5, "1")
		expectReserving("a", 5)
		gomega.Consistently(func(g gomega.Gomega) {
			cq := &kueue.ClusterQueue{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "a"}, cq)).To(gomega.Succeed())
			if cq.Status.FairSharing != nil {
				g.Expect(cq.Status.FairSharing.HistoricalBorrowingStatus).To(gomega.BeNil())
			}
			g.Expect(testingmetrics.CollectFilteredGaugeVec(metrics.ClusterQueueHistoricalBorrowing, map[string]string{"cluster_queue": "a"})).To(gomega.BeEmpty())
		}, behavioral.ConsistentDuration, behavioral.Interval).Should(gomega.Succeed())
		integration.FinishRunningWorkloadsInCQ(ctx, k8sClient, cqA, 5)
		expectReserving("a", 0)

		ginkgo.By("Seeding stale HistoricalBorrowingStatus on a and restarting under Borrowing strategy")
		fwk.StopManager(ctx)
		seedBorrowedCPU(cqA, "5", time.Now().Add(-2*time.Second))
		fwk.StartManager(ctx, cfg, managerAndSchedulerSetup(nil))

		ginkgo.By("Queueing equal demand on a and b; stale history is ignored so they split 2 cpu equally")
		queueBehindLender(lender, "b", "a")
		integration.FinishRunningWorkloadsInCQ(ctx, k8sClient, lender, 2)
		expectReserving("a", 1)
		expectReserving("b", 1)
	})

	ginkgo.It("decays remembered borrowing to zero and clears the status once borrowing stops", func() {
		// Short half-life so the recorded borrowing measurably decays within the
		// spec timeout, demonstrating the penalty fading back toward neutral.
		startHB(hbFairSharing(time.Second, time.Second))
		createFlavor()

		cqA := createQueue(cpuQueue("a", "all", "1").Obj())
		createQueue(cpuQueue("lender", "all", "5").Obj())

		ginkgo.By("a borrows 5 cpu and records history")
		createWorkloads("a", 6, "1")
		expectReserving("a", 6)
		eventuallyBorrowedCPU(cqA, func(g gomega.Gomega, borrowed resource.Quantity) {
			g.Expect(borrowed.CmpInt64(0)).To(gomega.Equal(1))
		})

		ginkgo.By("Releasing a's workloads and expecting the history to decay")
		integration.FinishRunningWorkloadsInCQ(ctx, k8sClient, cqA, 6)
		expectReserving("a", 0)
		eventuallyBorrowedCPU(cqA, func(g gomega.Gomega, borrowed resource.Quantity) {
			g.Expect(borrowed.Cmp(resource.MustParse("1"))).To(gomega.Equal(-1))
		})

		// Once the EMA fully decays below the epsilon, the controller writes a nil
		// status to clear it, so a stale value is not resurrected by seeding on a
		// later restart. MediumTimeout because reaching zero takes many half-lives.
		ginkgo.By("Expecting the fully decayed history to clear the persisted status and metric")
		gomega.Eventually(func(g gomega.Gomega) {
			cq := &kueue.ClusterQueue{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: "a"}, cq)).To(gomega.Succeed())
			g.Expect(cq.Status.FairSharing).ToNot(gomega.BeNil())
			g.Expect(cq.Status.FairSharing.HistoricalBorrowingStatus).To(gomega.BeNil())
			g.Expect(testingmetrics.CollectFilteredGaugeVec(metrics.ClusterQueueHistoricalBorrowing, map[string]string{"cluster_queue": "a"})).To(gomega.BeEmpty())
		}, behavioral.MediumTimeout, behavioral.Interval).Should(gomega.Succeed())
	})

	ginkgo.It("re-seeds from saved status and corrects the value on restart", func() {
		// Short sampling interval so the post-restart sample runs within the spec
		// timeout; half-life stays at 30s for the downtime decay assertion.
		startHB(hbFairSharing(time.Second, 30*time.Second))
		createFlavor()

		cqA := createQueue(cpuQueue("a", "all", "1").Obj())
		createQueue(cpuQueue("lender", "all", "5").Obj())

		ginkgo.By("a borrows and persists history")
		createWorkloads("a", 6, "1")
		expectReserving("a", 6)
		eventuallyBorrowedCPU(cqA, func(g gomega.Gomega, borrowed resource.Quantity) {
			g.Expect(borrowed.CmpInt64(0)).To(gomega.Equal(1))
		})

		// Delete (not finish) the workloads so the fresh cache rebuilt on restart
		// has zero current borrowing, isolating the seed-from-status decay.
		ginkgo.By("Deleting a's workloads so post-restart borrowing is zero")
		for _, wl := range wls {
			behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, wl, true)
		}
		wls = nil
		expectReserving("a", 0)

		ginkgo.By("Stopping the manager to discard the in-memory cache")
		fwk.StopManager(ctx)

		// Simulate downtime deterministically: pin a known borrowed value and a
		// lastUpdate one half-life in the past. The first post-restart sample
		// computes elapsed from this timestamp, so the value should halve.
		ginkgo.By("Patching the saved status to simulate one half-life of downtime")
		seedBorrowedCPU(cqA, "4", time.Now().Add(-30*time.Second))

		ginkgo.By("Restarting the manager with a fresh cache")
		startHB(hbFairSharing(time.Second, 30*time.Second))

		ginkgo.By("Expecting the restored value to be halved by the first sample")
		eventuallyBorrowedCPU(cqA, func(g gomega.Gomega, borrowed resource.Quantity) {
			// Restored from saved status (> 1 cpu) but decayed by ~one half-life
			// (< the saved 4 cpu): demonstrates seed-from-status + downtime decay.
			g.Expect(borrowed.Cmp(resource.MustParse("4"))).To(gomega.Equal(-1))
			g.Expect(borrowed.Cmp(resource.MustParse("1"))).To(gomega.Equal(1))
		})
	})

	ginkgo.It("re-seeds a Cohort from saved status and corrects the value on restart", func() {
		// Mirrors the ClusterQueue restart spec at cohort granularity: the cohort
		// reconciler must restore a cohort's history from its saved status and the
		// first post-restart sample must run (proving reconcile happened) by
		// decaying the restored value by ~one half-life of simulated downtime.
		startHB(hbFairSharing(time.Second, 30*time.Second))
		createFlavor()

		// Keep an idle member CQ under ch1 so current borrowing stays zero and
		// the seeded value decays cleanly without blending live borrowing.
		createCohort(utiltestingapi.MakeCohort("root").
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "8").Obj()).
			Obj())
		ch1 := createCohort(utiltestingapi.MakeCohort("ch1").Parent("root").Obj())
		createQueue(cpuQueue("a", "ch1", "1").Obj())

		ginkgo.By("Stopping the manager and seeding ch1 with one half-life of downtime")
		fwk.StopManager(ctx)
		seedBorrowedCPU(ch1, "4", time.Now().Add(-30*time.Second))

		ginkgo.By("Restarting the manager with a fresh cache")
		startHB(hbFairSharing(time.Second, 30*time.Second))

		ginkgo.By("Expecting the cohort's restored value to be halved by the first sample")
		eventuallyBorrowedCPU(ch1, func(g gomega.Gomega, borrowed resource.Quantity) {
			// ch1 has no current borrowing, so the restored 4 cpu only decays: a
			// value in (1, 4) proves both seed-from-status and that a post-restart
			// sample (reconcile) ran on the cohort path.
			g.Expect(borrowed.Cmp(resource.MustParse("4"))).To(gomega.Equal(-1))
			g.Expect(borrowed.Cmp(resource.MustParse("1"))).To(gomega.Equal(1))
		})
	})

	ginkgo.It("preempts a remembered borrower to reclaim cohort capacity", func() {
		// Long half-life keeps a's seeded history effectively constant, so its
		// inflated dominant resource share drives fair-sharing preemption end to
		// end, not just admission ordering.
		startHB(hbFairSharing(time.Second, time.Hour))
		createFlavor()

		preemption := kueue.ClusterQueuePreemption{
			ReclaimWithinCohort: kueue.PreemptionPolicyAny,
			WithinClusterQueue:  kueue.PreemptionPolicyLowerPriority,
		}
		cqA := createQueue(cpuQueue("a", "all", "1").Preemption(preemption).Obj())
		createQueue(cpuQueue("b", "all", "1").Preemption(preemption).Obj())
		createQueue(cpuQueue("lender", "all", "4").Obj())

		// Seed a with remembered borrowing deterministically via a restart, so
		// its share is high before any contention begins.
		ginkgo.By("Seeding a with remembered borrowing and restarting the manager")
		seedAndRestart(cqA, "5", hbFairSharing(time.Second, time.Hour))

		// lender leaves 1 cpu of its nominal quota idle for a to borrow, and b
		// runs within its nominal quota, filling the cohort.
		ginkgo.By("Filling the cohort: lender 3, a 2 (borrowing 1), b 1")
		createWorkloads("lender", 3, "1")
		expectReserving("lender", 3)
		createWorkloads("a", 2, "1")
		expectReserving("a", 2)
		createWorkloads("b", 1, "1")
		expectReserving("b", 1)

		// b's next workload makes it borrow 1 cpu, as much as a borrows now, so
		// neither fair-sharing strategy would preempt a on current borrowing
		// alone; a's remembered borrowing keeps its share high after the
		// removal, so LessThanOrEqualToFinalShare makes it the victim.
		ginkgo.By("b borrows and preempts a via fair sharing")
		createWorkloads("b", 1, "1")
		behavioral.ExpectPreemptedWorkloadsTotalMetric("b", "InCohortFairSharing", 1)
		integration.FinishEvictionOfWorkloadsInCQ(ctx, k8sClient, cqA, 1)
		expectReserving("b", 2)
		expectReserving("a", 1)
	})

	ginkgo.It("preempts a remembered borrowing cohort to reclaim capacity", func() {
		// Cohort analogue of the ClusterQueue preemption spec: the seeded history
		// lives on ch-a, so ch-a's inflated dominant resource share must make its
		// member CQ the LessThanOrEqualToFinalShare victim when the sibling
		// cohort borrows.
		startHB(hbFairSharing(time.Second, time.Hour))
		createFlavor()

		preemption := kueue.ClusterQueuePreemption{
			ReclaimWithinCohort: kueue.PreemptionPolicyAny,
			WithinClusterQueue:  kueue.PreemptionPolicyLowerPriority,
		}
		createCohort(utiltestingapi.MakeCohort("root").Obj())
		chA := createCohort(utiltestingapi.MakeCohort("ch-a").Parent("root").Obj())
		createCohort(utiltestingapi.MakeCohort("ch-b").Parent("root").Obj())
		cqA := createQueue(cpuQueue("cq-a", "ch-a", "1").Preemption(preemption).Obj())
		createQueue(cpuQueue("cq-b", "ch-b", "1").Preemption(preemption).Obj())
		createQueue(cpuQueue("lender", "root", "4").Obj())

		ginkgo.By("Seeding ch-a with remembered borrowing and restarting the manager")
		seedAndRestart(chA, "5", hbFairSharing(time.Second, time.Hour))

		ginkgo.By("Filling the cohort: lender 3, cq-a 2 (borrowing 1), cq-b 1")
		createWorkloads("lender", 3, "1")
		expectReserving("lender", 3)
		createWorkloads("cq-a", 2, "1")
		expectReserving("cq-a", 2)
		createWorkloads("cq-b", 1, "1")
		expectReserving("cq-b", 1)

		ginkgo.By("cq-b borrows and preempts cq-a via fair sharing")
		createWorkloads("cq-b", 1, "1")
		behavioral.ExpectPreemptedWorkloadsTotalMetric("cq-b", "InCohortFairSharing", 1)
		integration.FinishEvictionOfWorkloadsInCQ(ctx, k8sClient, cqA, 1)
		expectReserving("cq-b", 2)
		expectReserving("cq-a", 1)
	})

	ginkgo.It("does not preempt on a history-only tie", func() {
		// a and b borrow the cohort's single lendable cpu with equal workloads,
		// so only a's remembered borrowing separates them. LessThanInitialShare
		// passes on the history-adjusted shares (1000 < 1500) but not on current
		// shares (1000 < 1000), and LessThanOrEqualToFinalShare fails
		// (1000 <= 500), so b must not preempt a.
		fs := hbFairSharing(time.Second, time.Hour)
		startHB(fs)
		createFlavor()

		preemption := kueue.ClusterQueuePreemption{
			ReclaimWithinCohort: kueue.PreemptionPolicyAny,
			WithinClusterQueue:  kueue.PreemptionPolicyLowerPriority,
		}
		cqA := createQueue(cpuQueue("a", "all", "0").Preemption(preemption).Obj())
		createQueue(cpuQueue("b", "all", "0").Preemption(preemption).Obj())
		createQueue(cpuQueue("lender", "all", "1").Obj())

		ginkgo.By("Seeding a with 0.5 cpu of remembered borrowing and restarting the manager")
		fwk.StopManager(ctx)
		seedBorrowedCPU(cqA, "0.5", time.Now().Add(-2*time.Second))
		startHB(fs)
		eventuallyBorrowedCPU(cqA, func(g gomega.Gomega, borrowed resource.Quantity) {
			g.Expect(borrowed.IsZero()).To(gomega.BeFalse())
		})

		ginkgo.By("a borrows the lendable cpu, then b asks for the same amount")
		createWorkloads("a", 1, "1")
		expectReserving("a", 1)
		wlA := wls[len(wls)-1]
		createWorkloads("b", 1, "1")
		expectPending("b", 1)

		gomega.Consistently(func(g gomega.Gomega) {
			wl := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wlA), wl)).To(gomega.Succeed())
			g.Expect(wl.Status.Conditions).ToNot(utiltesting.HaveConditionStatusTrue(kueue.WorkloadEvicted))
		}, behavioral.LongConsistentDuration, behavioral.Interval).Should(gomega.Succeed())
		expectPending("b", 1)
	})

	ginkgo.It("retries a pending preemptor once history allows preemption", func() {
		// With k=2, LessThanOrEqualToFinalShare passes once a's remembered
		// borrowing reaches 0.5 cpu (1000 <= 2*1000*hA), about one half-life
		// after a starts borrowing. b is evaluated before that and parked as
		// inadmissible; nothing but the history change can make it retry.
		startHB(hbFairSharing(time.Second, 4*time.Second, "2"))
		createFlavor()

		preemption := kueue.ClusterQueuePreemption{
			ReclaimWithinCohort: kueue.PreemptionPolicyAny,
			WithinClusterQueue:  kueue.PreemptionPolicyLowerPriority,
		}
		cqA := createQueue(cpuQueue("a", "all", "0").Preemption(preemption).Obj())
		createQueue(cpuQueue("b", "all", "0").Preemption(preemption).Obj())
		createQueue(cpuQueue("lender", "all", "1").Obj())

		ginkgo.By("a borrows the lendable cpu, then b asks for the same amount")
		createWorkloads("a", 1, "1")
		expectReserving("a", 1)
		createWorkloads("b", 1, "1")
		expectPending("b", 1)

		ginkgo.By("b preempts a once a's history is large enough")
		behavioral.ExpectPreemptedWorkloadsTotalMetric("b", "InCohortFairSharing", 1)
		integration.FinishEvictionOfWorkloadsInCQ(ctx, k8sClient, cqA, 1)
		expectReserving("b", 1)
	})

	ginkgo.It("retries a pending cohort preemptor once cohort history allows preemption", func() {
		// Cohort analogue of the pending-preemptor retry spec: cq-a and cq-b sit
		// in sibling child cohorts ch-a and ch-b, so AlmostLCAs compares ch-a vs
		// ch-b and preemption becomes valid only once ch-a's sampled history
		// crosses 0.5 cpu at k=2.
		startHB(hbFairSharing(time.Second, 4*time.Second, "2"))
		createFlavor()

		preemption := kueue.ClusterQueuePreemption{
			ReclaimWithinCohort: kueue.PreemptionPolicyAny,
			WithinClusterQueue:  kueue.PreemptionPolicyLowerPriority,
		}
		createCohort(utiltestingapi.MakeCohort("root").Obj())
		createCohort(utiltestingapi.MakeCohort("ch-a").Parent("root").Obj())
		createCohort(utiltestingapi.MakeCohort("ch-b").Parent("root").Obj())
		cqA := createQueue(cpuQueue("cq-a", "ch-a", "0").Preemption(preemption).Obj())
		createQueue(cpuQueue("cq-b", "ch-b", "0").Preemption(preemption).Obj())
		createQueue(cpuQueue("lender", "root", "1").Obj())

		ginkgo.By("cq-a borrows the lendable cpu via ch-a, then cq-b asks for the same amount")
		createWorkloads("cq-a", 1, "1")
		expectReserving("cq-a", 1)
		createWorkloads("cq-b", 1, "1")
		expectPending("cq-b", 1)

		ginkgo.By("cq-b preempts cq-a once ch-a's history is large enough")
		behavioral.ExpectPreemptedWorkloadsTotalMetric("cq-b", "InCohortFairSharing", 1)
		integration.FinishEvictionOfWorkloadsInCQ(ctx, k8sClient, cqA, 1)
		expectReserving("cq-b", 1)
	})

	ginkgo.It("gives contested capacity to the staler borrower only when borrowingHistoryWeight > 0", func() {
		// a borrows the whole cohort, then b does; then both queue equal demand
		// behind a lender that frees one cpu at a time. Plain DRS ordering (k=0)
		// only sees current borrowing and alternates a and b; with k=8, b's
		// fresher history hands the contested cpu to a. Borrowing for two
		// half-lives (4.5 of 6 cpu) separates a and b by ~4x so a still leads
		// even when 1s sampling ticks fire during setup and the contest.
		targetHistory := resource.MustParse("4500m")
		contest := func(k string) (aWins int32, hist [2]float64) {
			ginkgo.GinkgoHelper()
			startHB(hbFairSharing(time.Second, 4*time.Second, k))
			if defaultFlavor == nil {
				createFlavor()
			}
			cohort := kueue.CohortReference("all-k" + k)
			a := createQueue(cpuQueue("a-k"+k, cohort, "0").Obj())
			b := createQueue(cpuQueue("b-k"+k, cohort, "0").Obj())
			lender := createQueue(cpuQueue("lender-k"+k, cohort, "6").Obj())

			for _, cq := range []*kueue.ClusterQueue{a, b} {
				ginkgo.By(fmt.Sprintf("k=%s: %s borrows all 6 cpu until it remembers 4.5 cpu, then stops", k, cq.Name))
				createWorkloads(cq.Name, 6, "1")
				expectReserving(cq.Name, 6)
				eventuallyBorrowedCPU(cq, func(g gomega.Gomega, borrowed resource.Quantity) {
					g.Expect(borrowed.Cmp(targetHistory)).To(gomega.BeNumerically(">=", 0))
				})
				integration.FinishRunningWorkloadsInCQ(ctx, k8sClient, cq, 6)
				expectReserving(cq.Name, 0)
			}

			ginkgo.By(fmt.Sprintf("k=%s: a and b queue 6 workloads each while the lender holds all capacity", k))
			createWorkloads(lender.Name, 6, "1")
			expectReserving(lender.Name, 6)
			createWorkloads(a.Name, 6, "1")
			createWorkloads(b.Name, 6, "1")
			expectPending(a.Name, 6)
			expectPending(b.Name, 6)
			histA, histB := borrowedCPU(gomega.Default, a), borrowedCPU(gomega.Default, b)
			hist = [2]float64{histA.AsApproximateFloat64(), histB.AsApproximateFloat64()}

			// ClusterQueue status is updated in 1s batches, so count running
			// workloads directly to keep the contest shorter than a sample.
			running := func(g gomega.Gomega) map[kueue.ClusterQueueReference]int32 {
				var list kueue.WorkloadList
				g.Expect(k8sClient.List(ctx, &list, client.InNamespace(ns.Name))).To(gomega.Succeed())
				counts := map[kueue.ClusterQueueReference]int32{}
				for _, wl := range list.Items {
					if wl.Status.Admission != nil && !apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueue.WorkloadFinished) {
						counts[wl.Status.Admission.ClusterQueue]++
					}
				}
				return counts
			}
			ginkgo.By(fmt.Sprintf("k=%s: the lender frees 6 cpu one at a time", k))
			for i := range int32(6) {
				integration.FinishRunningWorkloadsInCQ(ctx, k8sClient, lender, 1)
				gomega.Eventually(func(g gomega.Gomega) {
					counts := running(g)
					aWins = counts[kueue.ClusterQueueReference(a.Name)]
					g.Expect(aWins + counts[kueue.ClusterQueueReference(b.Name)]).To(gomega.Equal(i + 1))
				}, behavioral.Timeout, behavioral.ShortInterval).Should(gomega.Succeed())
			}
			return aWins, hist
		}

		aDRS, histDRS := contest("0")
		fwk.StopManager(ctx)
		aHB, histHB := contest("8")
		ginkgo.GinkgoLogr.Info("contested cpu won by a (of 6)", "plainDRS", aDRS, "historicalBorrowing", aHB,
			"historyAtContestDRS", histDRS, "historyAtContestHB", histHB)
		gomega.Expect(writeContestChart(aDRS, aHB, histDRS, histHB)).To(gomega.Succeed())

		gomega.Expect(aDRS).To(gomega.Equal(int32(3)), "plain DRS ordering alternates a and b")
		gomega.Expect(aHB).To(gomega.BeNumerically(">=", 5), "historical borrowing favors the staler borrower a")
	})
})

// writeContestChart writes a bar chart of the contested cpu each queue won
// under plain DRS ordering and historical borrowing to ARTIFACTS, if set.
func writeContestChart(aDRS, aHB int32, histDRS, histHB [2]float64) error {
	dir := os.Getenv("ARTIFACTS")
	if dir == "" {
		return nil
	}
	html := fmt.Sprintf(contestChartTemplate, histDRS[0], histDRS[1], histHB[0], histHB[1], aDRS, aHB, 6-aDRS, 6-aHB)
	return os.WriteFile(filepath.Join(dir, "historical-borrowing-contest.html"), []byte(html), 0o644)
}

const contestChartTemplate = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Historical borrowing vs plain DRS: contested capacity</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
<style>
  body { font-family: system-ui, sans-serif; margin: 24px; color: #222; }
  .chart, p { max-width: 800px; }
</style>
</head>
<body>
<h1>Who gets contested capacity: plain DRS vs historical borrowing</h1>
<p>Queue <b>a</b> borrows the whole Cohort (6 CPU) and stops, then queue <b>b</b> does the
same. Both then queue equal demand while a lender frees 6 CPU one at a time. Plain DRS
ordering only sees current borrowing, so it alternates between them. Historical borrowing
also remembers that b borrowed more recently, so a gets the capacity.</p>
<p>Remembered borrowing when the contest starts: plain DRS run a = %.2f, b = %.2f CPU;
historical borrowing run a = %.2f, b = %.2f CPU.</p>
<div class="chart"><canvas id="c"></canvas></div>
<script>
new Chart(document.getElementById('c'), {
  type: 'bar',
  data: {
    labels: ['plain DRS (borrowingHistoryWeight: 0)', 'historical borrowing (borrowingHistoryWeight: 8)'],
    datasets: [
      { label: 'a (borrowed earlier)', data: [%d, %d], backgroundColor: '#d62728' },
      { label: 'b (borrowed more recently)', data: [%d, %d], backgroundColor: '#1f77b4' }
    ]
  },
  options: {
    plugins: { title: { display: true, text: 'Contested CPU won by each queue (6 one-CPU workloads)' } },
    scales: { y: { beginAtZero: true, max: 6, title: { display: true, text: 'CPU won' } } }
  }
});
</script>
</body>
</html>
`
