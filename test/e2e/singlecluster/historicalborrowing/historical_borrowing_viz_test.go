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

package historicalborrowing

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
	testingjob "sigs.k8s.io/kueue/pkg/util/testingjobs/job"
	"sigs.k8s.io/kueue/test/util/behavioral"
	"sigs.k8s.io/kueue/test/util/behavioral/e2e"
)

// Scenario tuning. Two ClusterQueues share a lending Cohort. Their own nominal
// quota is tiny, so their dominant resource share is driven almost entirely by
// borrowing, which is what historical borrowing remembers and decays.
const (
	cohortName = "hb-root"
	cqAName    = "hb-a"
	cqBName    = "hb-b"

	jobCPU    = "200m" // per workload
	cqCPU     = "200m" // minimal nominal quota per ClusterQueue
	cohortCPU = "2"    // lendable capacity shared by the cohort

	slotsPerQueue = 12 // concurrent in-flight jobs each queue tries to keep

	minRunSeconds = 2
	maxRunSeconds = 5

	pollInterval = time.Second
)

// sample is one polled data point of the two ClusterQueues' status.
type sample struct {
	T          float64 `json:"t"`
	AReserving int     `json:"aReserving"`
	BReserving int     `json:"bReserving"`
	AHist      float64 `json:"aHist"`
	BHist      float64 `json:"bHist"`
	AShare     int64   `json:"aShare"`
	BShare     int64   `json:"bShare"`
	// ACumCPU/BCumCPU are cumulative admitted cpu-seconds (reserving usage
	// integrated over time). They measure long-term fairness: equal cumulative
	// usage means each queue got an equal share of capacity over the whole run.
	ACumCPU float64 `json:"aCum"`
	BCumCPU float64 `json:"bCum"`
}

// cpuCores parses a cpu quantity string into cores (e.g. "200m" -> 0.2).
func cpuCores(s string) float64 {
	q := resource.MustParse(s)
	return q.AsApproximateFloat64()
}

var _ = ginkgo.Describe("Historical Borrowing visualization", ginkgo.Label("feature:fairsharing"), func() {
	ginkgo.It("drives two ClusterQueues and charts historical usage over time", func() {
		warmup := envDuration("HBVIZ_WARMUP_SECONDS", 20*time.Second)
		total := envDuration("HBVIZ_TOTAL_SECONDS", 60*time.Second)

		ns := behavioral.CreateNamespaceFromPrefixWithLog(ctx, k8sClient, "hb-viz-")
		ginkgo.DeferCleanup(func() {
			_ = behavioral.DeleteNamespace(ctx, k8sClient, ns)
		})

		flavor := utiltestingapi.MakeResourceFlavor("hb-default").Obj()
		gomega.Expect(k8sClient.Create(ctx, flavor)).To(gomega.Succeed())

		cohort := utiltestingapi.MakeCohort(cohortName).
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas("hb-default").Resource(corev1.ResourceCPU, cohortCPU).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, cohort)).To(gomega.Succeed())

		cqA := newCQ(cqAName)
		cqB := newCQ(cqBName)
		gomega.Expect(k8sClient.Create(ctx, cqA)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, cqB)).To(gomega.Succeed())
		behavioral.ExpectClusterQueuesToBeActive(ctx, k8sClient, cqA, cqB)

		lqA := utiltestingapi.MakeLocalQueue(cqAName, ns.Name).ClusterQueue(cqAName).Obj()
		lqB := utiltestingapi.MakeLocalQueue(cqBName, ns.Name).ClusterQueue(cqBName).Obj()
		gomega.Expect(k8sClient.Create(ctx, lqA)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, lqB)).To(gomega.Succeed())

		ginkgo.DeferCleanup(func() {
			bg := context.Background()
			for _, o := range []client.Object{cqA, cqB, cohort, flavor} {
				_ = k8sClient.Delete(bg, o, client.PropagationPolicy(metav1.DeletePropagationBackground))
			}
		})

		start := time.Now()
		warmEnd := start.Add(warmup)
		deadline := start.Add(total)

		var (
			samples []sample
			mu      sync.Mutex
			wg      sync.WaitGroup
		)

		ginkgo.By(fmt.Sprintf("running for %s (hb-b joins after %s)", total, warmup))

		wg.Add(1)
		go pollStatus(&wg, start, deadline, &samples, &mu, cqAName, cqBName)

		// hb-a borrows from the start; hb-b joins only after the warm-up, by which
		// point hb-a has built up historical borrowing.
		for i := 0; i < slotsPerQueue; i++ {
			wg.Add(1)
			go runWorker(&wg, cqAName, ns.Name, start, deadline)
			wg.Add(1)
			go runWorker(&wg, cqBName, ns.Name, warmEnd, deadline)
		}

		wg.Wait()

		path, err := writeHTML(samples, warmup.Seconds())
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		ginkgo.GinkgoLogr.Info("historical borrowing visualization written", "path", path, "samples", len(samples))
	})

	// This case probes long-term (cumulative) fairness. hb-a runs ALONE for many
	// half-lives, building a large head start, then both queues saturate. The
	// score uses current + k * EMA, and the EMA forgets borrowing after a few
	// half-lives, so the make-up hb-b receives in phase 2 is bounded and does
	// not repay hb-a's lead: history is recency-weighted, not a debt ledger. The
	// chart and the final assertion make that gap explicit.
	ginkgo.It("is recency-weighted, not a debt ledger: hb-a keeps a cumulative lead after an early solo burst", func() {
		// Half-life is 10s (see the e2e config), comparable to the phases, so the
		// EMA penalty persists into phase 2 and hb-b gets a catch-up window.
		phase1 := envDuration("HBFAIR_PHASE1_SECONDS", 20*time.Second)
		phase2 := envDuration("HBFAIR_PHASE2_SECONDS", 40*time.Second)

		const (
			fairCohort = "hbf-root"
			fairFlavor = "hbf-default"
			fairA      = "hbf-a"
			fairB      = "hbf-b"
		)

		ns := behavioral.CreateNamespaceFromPrefixWithLog(ctx, k8sClient, "hb-fair-")
		ginkgo.DeferCleanup(func() {
			_ = behavioral.DeleteNamespace(ctx, k8sClient, ns)
		})

		flavor := utiltestingapi.MakeResourceFlavor(fairFlavor).Obj()
		gomega.Expect(k8sClient.Create(ctx, flavor)).To(gomega.Succeed())

		cohort := utiltestingapi.MakeCohort(fairCohort).
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas(fairFlavor).Resource(corev1.ResourceCPU, cohortCPU).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, cohort)).To(gomega.Succeed())

		cqA := newCQNamed(fairA, fairCohort, fairFlavor)
		cqB := newCQNamed(fairB, fairCohort, fairFlavor)
		gomega.Expect(k8sClient.Create(ctx, cqA)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, cqB)).To(gomega.Succeed())
		behavioral.ExpectClusterQueuesToBeActive(ctx, k8sClient, cqA, cqB)

		lqA := utiltestingapi.MakeLocalQueue(fairA, ns.Name).ClusterQueue(fairA).Obj()
		lqB := utiltestingapi.MakeLocalQueue(fairB, ns.Name).ClusterQueue(fairB).Obj()
		gomega.Expect(k8sClient.Create(ctx, lqA)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, lqB)).To(gomega.Succeed())

		ginkgo.DeferCleanup(func() {
			bg := context.Background()
			for _, o := range []client.Object{cqA, cqB, cohort, flavor} {
				_ = k8sClient.Delete(bg, o, client.PropagationPolicy(metav1.DeletePropagationBackground))
			}
		})

		start := time.Now()
		phase1End := start.Add(phase1)
		deadline := start.Add(phase1 + phase2)

		var (
			samples []sample
			mu      sync.Mutex
			wg      sync.WaitGroup
		)

		ginkgo.By(fmt.Sprintf("phase1=%s (hb-a alone), phase2=%s (both saturate)", phase1, phase2))

		wg.Add(1)
		go pollStatus(&wg, start, deadline, &samples, &mu, fairA, fairB)

		// hb-a borrows alone for all of phase 1; hb-b only starts demanding in
		// phase 2.
		for i := 0; i < slotsPerQueue; i++ {
			wg.Add(1)
			go runWorker(&wg, fairA, ns.Name, start, deadline)
			wg.Add(1)
			go runWorker(&wg, fairB, ns.Name, phase1End, deadline)
		}

		wg.Wait()

		path, err := writeFairnessHTML(samples, phase1.Seconds())
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		gomega.Expect(samples).NotTo(gomega.BeEmpty())
		last := samples[len(samples)-1]
		ginkgo.GinkgoLogr.Info("long-term fairness result",
			"path", path, "samples", len(samples),
			"aCumCPUSeconds", last.ACumCPU, "bCumCPUSeconds", last.BCumCPU,
			"gapCPUSeconds", last.ACumCPU-last.BCumCPU)

		// The headline result: even after phase 2, hb-a's cumulative usage still
		// exceeds hb-b's. A bounded-memory EMA gives no credit for the long time
		// hb-b was starved, so the head start is never repaid.
		gomega.Expect(last.ACumCPU).To(gomega.BeNumerically(">", last.BCumCPU),
			"expected hb-a to retain a cumulative lead: decayed history does not repay past borrowing")
	})

	// This case shows that historical borrowing is recency-weighted. team-a
	// accrues alone, then stops; team-b accrues alone, then stops; finally both
	// compete. By the time they compete, team-a's EMA has decayed for a whole
	// phase while team-b's is fresh, so team-b carries the larger remembered
	// borrowing and team-a is favored for the contested capacity at first.
	ginkgo.It("is recency-weighted: team-a accrues, then team-b, then both compete and team-b's fresher history is penalized", func() {
		p1 := envDuration("HBREC_PHASE1_SECONDS", 20*time.Second) // team-a alone
		p2 := envDuration("HBREC_PHASE2_SECONDS", 20*time.Second) // team-b alone
		p3 := envDuration("HBREC_PHASE3_SECONDS", 20*time.Second) // both compete

		const (
			recCohort = "hbr-root"
			recFlavor = "hbr-default"
			recA      = "hbr-a"
			recB      = "hbr-b"
		)

		ns := behavioral.CreateNamespaceFromPrefixWithLog(ctx, k8sClient, "hb-rec-")
		ginkgo.DeferCleanup(func() {
			_ = behavioral.DeleteNamespace(ctx, k8sClient, ns)
		})

		flavor := utiltestingapi.MakeResourceFlavor(recFlavor).Obj()
		gomega.Expect(k8sClient.Create(ctx, flavor)).To(gomega.Succeed())

		cohort := utiltestingapi.MakeCohort(recCohort).
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas(recFlavor).Resource(corev1.ResourceCPU, cohortCPU).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, cohort)).To(gomega.Succeed())

		cqA := newCQNamed(recA, recCohort, recFlavor)
		cqB := newCQNamed(recB, recCohort, recFlavor)
		gomega.Expect(k8sClient.Create(ctx, cqA)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, cqB)).To(gomega.Succeed())
		behavioral.ExpectClusterQueuesToBeActive(ctx, k8sClient, cqA, cqB)

		lqA := utiltestingapi.MakeLocalQueue(recA, ns.Name).ClusterQueue(recA).Obj()
		lqB := utiltestingapi.MakeLocalQueue(recB, ns.Name).ClusterQueue(recB).Obj()
		gomega.Expect(k8sClient.Create(ctx, lqA)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, lqB)).To(gomega.Succeed())

		ginkgo.DeferCleanup(func() {
			bg := context.Background()
			for _, o := range []client.Object{cqA, cqB, cohort, flavor} {
				_ = k8sClient.Delete(bg, o, client.PropagationPolicy(metav1.DeletePropagationBackground))
			}
		})

		start := time.Now()
		p1End := start.Add(p1)
		p2End := start.Add(p1 + p2)
		deadline := start.Add(p1 + p2 + p3)

		var (
			samples []sample
			mu      sync.Mutex
			wg      sync.WaitGroup
		)

		ginkgo.By(fmt.Sprintf("phase1=%s (team-a alone), phase2=%s (team-b alone), phase3=%s (both compete)", p1, p2, p3))

		wg.Add(1)
		go pollStatus(&wg, start, deadline, &samples, &mu, recA, recB)

		// team-a borrows only in phase 1 (then stops); team-b borrows only in
		// phase 2 (then stops); both borrow in phase 3.
		for i := 0; i < slotsPerQueue; i++ {
			wg.Add(1)
			go runWorker(&wg, recA, ns.Name, start, p1End) // phase 1
			wg.Add(1)
			go runWorker(&wg, recB, ns.Name, p1End, p2End) // phase 2
			wg.Add(1)
			go runWorker(&wg, recA, ns.Name, p2End, deadline) // phase 3
			wg.Add(1)
			go runWorker(&wg, recB, ns.Name, p2End, deadline) // phase 3
		}

		wg.Wait()

		path, err := writeRecencyHTML(samples, p1.Seconds(), (p1 + p2).Seconds())
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		gomega.Expect(samples).NotTo(gomega.BeEmpty())

		// At the start of phase 3, team-a's history has decayed for a full phase
		// while team-b's is fresh, so team-b carries the larger remembered
		// borrowing. Find the first sample at/after the phase-3 boundary.
		var atCompete *sample
		for i := range samples {
			if samples[i].T >= (p1 + p2).Seconds() {
				atCompete = &samples[i]
				break
			}
		}
		gomega.Expect(atCompete).NotTo(gomega.BeNil())
		ginkgo.GinkgoLogr.Info("recency result at compete start",
			"path", path, "samples", len(samples),
			"aHist", atCompete.AHist, "bHist", atCompete.BHist,
			"aShare", atCompete.AShare, "bShare", atCompete.BShare)

		gomega.Expect(atCompete.BHist).To(gomega.BeNumerically(">", atCompete.AHist),
			"expected team-b's fresher history to exceed team-a's decayed history at the start of competition")
	})

	// This case shows Cohort-level historical borrowing across sibling
	// ClusterQueues in a sub-cohort (Story 3 in KEP-9734).
	// Hierarchy:
	//   hbc-root (2 CPU)
	//   ├── hbc-dept-a (0 CPU): hbc-a1 (100m), hbc-a2 (100m)
	//   └── hbc-dept-b (0 CPU): hbc-b1 (200m)
	// In phase 1, only hbc-a1 bursts, accumulating historical borrowing on both
	// hbc-a1 and its parent Cohort hbc-dept-a. In phase 2, hbc-a1 stops
	// completely and hbc-a2 (which has zero history of its own) competes against
	// hbc-b1. Because hbc-dept-a carries the cohort-level historical borrowing
	// penalty, hbc-b1 is prioritized over hbc-a2 until hbc-dept-a's history decays.
	ginkgo.It("penalizes a sibling ClusterQueue via parent Cohort historical borrowing after a sub-cohort burst", func() {
		phase1 := envDuration("HBC_PHASE1_SECONDS", 20*time.Second)
		phase2 := envDuration("HBC_PHASE2_SECONDS", 40*time.Second)

		const (
			rootCohort  = "hbc-root"
			deptACohort = "hbc-dept-a"
			deptBCohort = "hbc-dept-b"
			flavorName  = "hbc-default"
			cqA1Name    = "hbc-a1"
			cqA2Name    = "hbc-a2"
			cqB1Name    = "hbc-b1"
		)

		ns := behavioral.CreateNamespaceFromPrefixWithLog(ctx, k8sClient, "hb-cohort-")
		ginkgo.DeferCleanup(func() {
			_ = behavioral.DeleteNamespace(ctx, k8sClient, ns)
		})

		flavor := utiltestingapi.MakeResourceFlavor(flavorName).Obj()
		gomega.Expect(k8sClient.Create(ctx, flavor)).To(gomega.Succeed())

		root := utiltestingapi.MakeCohort(rootCohort).
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas(flavorName).Resource(corev1.ResourceCPU, cohortCPU).Obj()).
			Obj()
		deptA := utiltestingapi.MakeCohort(deptACohort).Parent(kueue.CohortReference(rootCohort)).Obj()
		deptB := utiltestingapi.MakeCohort(deptBCohort).Parent(kueue.CohortReference(rootCohort)).Obj()
		gomega.Expect(k8sClient.Create(ctx, root)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, deptA)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, deptB)).To(gomega.Succeed())

		cqA1 := newCQNamedWithQuota(cqA1Name, deptACohort, flavorName, "100m")
		cqA2 := newCQNamedWithQuota(cqA2Name, deptACohort, flavorName, "100m")
		cqB1 := newCQNamedWithQuota(cqB1Name, deptBCohort, flavorName, "200m")
		gomega.Expect(k8sClient.Create(ctx, cqA1)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, cqA2)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, cqB1)).To(gomega.Succeed())
		behavioral.ExpectClusterQueuesToBeActive(ctx, k8sClient, cqA1, cqA2, cqB1)

		for _, name := range []string{cqA1Name, cqA2Name, cqB1Name} {
			lq := utiltestingapi.MakeLocalQueue(name, ns.Name).ClusterQueue(name).Obj()
			gomega.Expect(k8sClient.Create(ctx, lq)).To(gomega.Succeed())
		}

		ginkgo.DeferCleanup(func() {
			bg := context.Background()
			for _, o := range []client.Object{cqA1, cqA2, cqB1, deptA, deptB, root, flavor} {
				_ = k8sClient.Delete(bg, o, client.PropagationPolicy(metav1.DeletePropagationBackground))
			}
		})

		start := time.Now()
		phase1End := start.Add(phase1)
		deadline := start.Add(phase1 + phase2)

		var (
			samples []cohortSample
			mu      sync.Mutex
			wg      sync.WaitGroup
		)

		ginkgo.By(fmt.Sprintf("phase1=%s (hbc-a1 bursts in hbc-dept-a), phase2=%s (hbc-a2 vs hbc-b1)", phase1, phase2))

		wg.Add(1)
		go pollCohortStatus(&wg, start, deadline, &samples, &mu, deptACohort, deptBCohort, cqA1Name, cqA2Name, cqB1Name, "")

		for i := 0; i < slotsPerQueue; i++ {
			wg.Add(1)
			go runWorker(&wg, cqA1Name, ns.Name, start, phase1End) // phase 1: hbc-a1 bursts alone
			wg.Add(1)
			go runWorker(&wg, cqA2Name, ns.Name, phase1End, deadline) // phase 2: fresh sibling hbc-a2
			wg.Add(1)
			go runWorker(&wg, cqB1Name, ns.Name, phase1End, deadline) // phase 2: peer cohort hbc-b1
		}

		wg.Wait()

		path, err := writeCohortHandoffHTML(samples, phase1.Seconds())
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(samples).NotTo(gomega.BeEmpty())

		var atHandoff *cohortSample
		for i := range samples {
			if samples[i].T >= phase1.Seconds() {
				atHandoff = &samples[i]
				break
			}
		}
		gomega.Expect(atHandoff).NotTo(gomega.BeNil())
		last := samples[len(samples)-1]
		ginkgo.GinkgoLogr.Info("cohort handoff result",
			"path", path, "samples", len(samples),
			"aCohortHistAtHandoff", atHandoff.ACohortHist,
			"bCohortHistAtHandoff", atHandoff.BCohortHist,
			"aCohortShareAtHandoff", atHandoff.ACohortShare,
			"bCohortShareAtHandoff", atHandoff.BCohortShare,
			"a2CumCPUSeconds", last.A2CumCPU,
			"bCumCPUSeconds", last.BCumCPU)

		gomega.Expect(atHandoff.ACohortHist).To(gomega.BeNumerically(">", atHandoff.BCohortHist),
			"expected hbc-dept-a Cohort to carry remembered borrowing into phase 2")
		gomega.Expect(last.BCumCPU).To(gomega.BeNumerically(">", last.A2CumCPU),
			"expected hbc-b1 to receive more capacity than fresh sibling hbc-a2 because parent Cohort hbc-dept-a is penalized")
	})

	// This case shows recency-weighted Historical Borrowing between two
	// multi-queue sub-cohorts (hbcr-dept-a vs hbcr-dept-b).
	// Phase 1: hbcr-dept-a (queues a1 + a2) bursts alone.
	// Phase 2: hbcr-dept-b (queues b1 + b2) bursts alone while hbcr-dept-a decays.
	// Phase 3: all four queues across both sub-cohorts compete; hbcr-dept-b has
	// the fresher cohort-level history, so hbcr-dept-a is favored first.
	ginkgo.It("is recency-weighted across sibling Cohorts: dept-a bursts, then dept-b bursts, then both sub-cohorts compete", func() {
		p1 := envDuration("HBCR_PHASE1_SECONDS", 20*time.Second)
		p2 := envDuration("HBCR_PHASE2_SECONDS", 20*time.Second)
		p3 := envDuration("HBCR_PHASE3_SECONDS", 20*time.Second)

		const (
			rootCohort  = "hbcr-root"
			deptACohort = "hbcr-dept-a"
			deptBCohort = "hbcr-dept-b"
			flavorName  = "hbcr-default"
			cqA1Name    = "hbcr-a1"
			cqA2Name    = "hbcr-a2"
			cqB1Name    = "hbcr-b1"
			cqB2Name    = "hbcr-b2"
		)

		ns := behavioral.CreateNamespaceFromPrefixWithLog(ctx, k8sClient, "hb-crec-")
		ginkgo.DeferCleanup(func() {
			_ = behavioral.DeleteNamespace(ctx, k8sClient, ns)
		})

		flavor := utiltestingapi.MakeResourceFlavor(flavorName).Obj()
		gomega.Expect(k8sClient.Create(ctx, flavor)).To(gomega.Succeed())

		root := utiltestingapi.MakeCohort(rootCohort).
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas(flavorName).Resource(corev1.ResourceCPU, cohortCPU).Obj()).
			Obj()
		deptA := utiltestingapi.MakeCohort(deptACohort).Parent(kueue.CohortReference(rootCohort)).Obj()
		deptB := utiltestingapi.MakeCohort(deptBCohort).Parent(kueue.CohortReference(rootCohort)).Obj()
		gomega.Expect(k8sClient.Create(ctx, root)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, deptA)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, deptB)).To(gomega.Succeed())

		cqA1 := newCQNamedWithQuota(cqA1Name, deptACohort, flavorName, "100m")
		cqA2 := newCQNamedWithQuota(cqA2Name, deptACohort, flavorName, "100m")
		cqB1 := newCQNamedWithQuota(cqB1Name, deptBCohort, flavorName, "100m")
		cqB2 := newCQNamedWithQuota(cqB2Name, deptBCohort, flavorName, "100m")
		gomega.Expect(k8sClient.Create(ctx, cqA1)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, cqA2)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, cqB1)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, cqB2)).To(gomega.Succeed())
		behavioral.ExpectClusterQueuesToBeActive(ctx, k8sClient, cqA1, cqA2, cqB1, cqB2)

		for _, name := range []string{cqA1Name, cqA2Name, cqB1Name, cqB2Name} {
			lq := utiltestingapi.MakeLocalQueue(name, ns.Name).ClusterQueue(name).Obj()
			gomega.Expect(k8sClient.Create(ctx, lq)).To(gomega.Succeed())
		}

		ginkgo.DeferCleanup(func() {
			bg := context.Background()
			for _, o := range []client.Object{cqA1, cqA2, cqB1, cqB2, deptA, deptB, root, flavor} {
				_ = k8sClient.Delete(bg, o, client.PropagationPolicy(metav1.DeletePropagationBackground))
			}
		})

		start := time.Now()
		p1End := start.Add(p1)
		p2End := start.Add(p1 + p2)
		deadline := start.Add(p1 + p2 + p3)

		var (
			samples []cohortSample
			mu      sync.Mutex
			wg      sync.WaitGroup
		)

		ginkgo.By(fmt.Sprintf("phase1=%s (dept-a alone), phase2=%s (dept-b alone), phase3=%s (both sub-cohorts compete)", p1, p2, p3))

		wg.Add(1)
		go pollCohortStatus(&wg, start, deadline, &samples, &mu, deptACohort, deptBCohort, cqA1Name, cqA2Name, cqB1Name, cqB2Name)

		perQueueSlots := slotsPerQueue / 2
		for i := 0; i < perQueueSlots; i++ {
			// Phase 1: dept-a (a1 + a2)
			wg.Add(1)
			go runWorker(&wg, cqA1Name, ns.Name, start, p1End)
			wg.Add(1)
			go runWorker(&wg, cqA2Name, ns.Name, start, p1End)
			// Phase 2: dept-b (b1 + b2)
			wg.Add(1)
			go runWorker(&wg, cqB1Name, ns.Name, p1End, p2End)
			wg.Add(1)
			go runWorker(&wg, cqB2Name, ns.Name, p1End, p2End)
			// Phase 3: both sub-cohorts compete
			wg.Add(1)
			go runWorker(&wg, cqA1Name, ns.Name, p2End, deadline)
			wg.Add(1)
			go runWorker(&wg, cqA2Name, ns.Name, p2End, deadline)
			wg.Add(1)
			go runWorker(&wg, cqB1Name, ns.Name, p2End, deadline)
			wg.Add(1)
			go runWorker(&wg, cqB2Name, ns.Name, p2End, deadline)
		}

		wg.Wait()

		path, err := writeCohortRecencyHTML(samples, p1.Seconds(), (p1 + p2).Seconds())
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(samples).NotTo(gomega.BeEmpty())

		var atCompete *cohortSample
		for i := range samples {
			if samples[i].T >= (p1 + p2).Seconds() {
				atCompete = &samples[i]
				break
			}
		}
		gomega.Expect(atCompete).NotTo(gomega.BeNil())
		ginkgo.GinkgoLogr.Info("cohort recency result at compete start",
			"path", path, "samples", len(samples),
			"aCohortHist", atCompete.ACohortHist, "bCohortHist", atCompete.BCohortHist,
			"aCohortShare", atCompete.ACohortShare, "bCohortShare", atCompete.BCohortShare)

		gomega.Expect(atCompete.BCohortHist).To(gomega.BeNumerically(">", atCompete.ACohortHist),
			"expected dept-b Cohort's fresher history to exceed dept-a Cohort's decayed history at the start of competition")
	})

	// This case shows two-level (inter-Cohort + intra-Cohort) historical borrowing
	// operating simultaneously:
	//   hbch-root (2 CPU)
	//   ├── hbch-dept-a (0 CPU): hbch-a1 (100m), hbch-a2 (100m)
	//   └── hbch-dept-b (0 CPU): hbch-b1 (200m)
	// In phase 1, only hbch-a1 bursts, building history on both CQ hbch-a1 and
	// Cohort hbch-dept-a. In phase 2, all three queues (hbch-a1, hbch-a2, and
	// hbch-b1) demand continuously:
	//   - Inter-cohort: hbch-dept-b (0 history) beats hbch-dept-a (high history),
	//     so hbch-b1 gets the largest share of capacity in phase 2.
	//   - Intra-cohort: within hbch-dept-a, fresh sibling hbch-a2 (0 history)
	//     beats heavy past borrower hbch-a1 (high history), so in phase 2
	//     cumulative usage follows hbch-b1 > hbch-a2 > hbch-a1.
	ginkgo.It("ranks both inter-cohort and intra-cohort queues simultaneously: b1 > a2 > a1 after a1 bursts", func() {
		phase1 := envDuration("HBCH_PHASE1_SECONDS", 20*time.Second)
		phase2 := envDuration("HBCH_PHASE2_SECONDS", 40*time.Second)

		const (
			rootCohort  = "hbch-root"
			deptACohort = "hbch-dept-a"
			deptBCohort = "hbch-dept-b"
			flavorName  = "hbch-default"
			cqA1Name    = "hbch-a1"
			cqA2Name    = "hbch-a2"
			cqB1Name    = "hbch-b1"
		)

		ns := behavioral.CreateNamespaceFromPrefixWithLog(ctx, k8sClient, "hb-chier-")
		ginkgo.DeferCleanup(func() {
			_ = behavioral.DeleteNamespace(ctx, k8sClient, ns)
		})

		flavor := utiltestingapi.MakeResourceFlavor(flavorName).Obj()
		gomega.Expect(k8sClient.Create(ctx, flavor)).To(gomega.Succeed())

		root := utiltestingapi.MakeCohort(rootCohort).
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas(flavorName).Resource(corev1.ResourceCPU, cohortCPU).Obj()).
			Obj()
		deptA := utiltestingapi.MakeCohort(deptACohort).Parent(kueue.CohortReference(rootCohort)).Obj()
		deptB := utiltestingapi.MakeCohort(deptBCohort).Parent(kueue.CohortReference(rootCohort)).Obj()
		gomega.Expect(k8sClient.Create(ctx, root)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, deptA)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, deptB)).To(gomega.Succeed())

		cqA1 := newCQNamedWithQuota(cqA1Name, deptACohort, flavorName, "100m")
		cqA2 := newCQNamedWithQuota(cqA2Name, deptACohort, flavorName, "100m")
		cqB1 := newCQNamedWithQuota(cqB1Name, deptBCohort, flavorName, "200m")
		gomega.Expect(k8sClient.Create(ctx, cqA1)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, cqA2)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, cqB1)).To(gomega.Succeed())
		behavioral.ExpectClusterQueuesToBeActive(ctx, k8sClient, cqA1, cqA2, cqB1)

		for _, name := range []string{cqA1Name, cqA2Name, cqB1Name} {
			lq := utiltestingapi.MakeLocalQueue(name, ns.Name).ClusterQueue(name).Obj()
			gomega.Expect(k8sClient.Create(ctx, lq)).To(gomega.Succeed())
		}

		ginkgo.DeferCleanup(func() {
			bg := context.Background()
			for _, o := range []client.Object{cqA1, cqA2, cqB1, deptA, deptB, root, flavor} {
				_ = k8sClient.Delete(bg, o, client.PropagationPolicy(metav1.DeletePropagationBackground))
			}
		})

		start := time.Now()
		phase1End := start.Add(phase1)
		deadline := start.Add(phase1 + phase2)

		var (
			samples []cohortSample
			mu      sync.Mutex
			wg      sync.WaitGroup
		)

		ginkgo.By(fmt.Sprintf("phase1=%s (hbch-a1 alone), phase2=%s (hbch-a1, hbch-a2, and hbch-b1 all compete)", phase1, phase2))

		wg.Add(1)
		go pollCohortStatus(&wg, start, deadline, &samples, &mu, deptACohort, deptBCohort, cqA1Name, cqA2Name, cqB1Name, "")

		perDeptASlots := slotsPerQueue / 2
		for i := 0; i < perDeptASlots; i++ {
			// hbch-a1 runs across both phases (6 workers in phase 1 + 6 extra in phase 1 = 12 in phase 1, 6 in phase 2)
			wg.Add(1)
			go runWorker(&wg, cqA1Name, ns.Name, start, deadline)
			wg.Add(1)
			go runWorker(&wg, cqA1Name, ns.Name, start, phase1End)
			// hbch-a2 joins in phase 2 (6 workers)
			wg.Add(1)
			go runWorker(&wg, cqA2Name, ns.Name, phase1End, deadline)
		}
		for i := 0; i < slotsPerQueue; i++ {
			// hbch-b1 joins in phase 2 (12 workers)
			wg.Add(1)
			go runWorker(&wg, cqB1Name, ns.Name, phase1End, deadline)
		}

		wg.Wait()

		path, err := writeCohortHierarchyHTML(samples, phase1.Seconds())
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(samples).NotTo(gomega.BeEmpty())

		var atP1End *cohortSample
		for i := range samples {
			if samples[i].T >= phase1.Seconds() {
				atP1End = &samples[i]
				break
			}
		}
		gomega.Expect(atP1End).NotTo(gomega.BeNil())
		last := samples[len(samples)-1]
		a1Phase2 := last.A1CumCPU - atP1End.A1CumCPU
		a2Phase2 := last.A2CumCPU - atP1End.A2CumCPU
		b1Phase2 := last.BCumCPU - atP1End.BCumCPU

		ginkgo.GinkgoLogr.Info("two-level hierarchy result in phase 2",
			"path", path, "samples", len(samples),
			"b1Phase2CPUSeconds", b1Phase2,
			"a2Phase2CPUSeconds", a2Phase2,
			"a1Phase2CPUSeconds", a1Phase2)

		gomega.Expect(b1Phase2).To(gomega.BeNumerically(">", a2Phase2),
			"expected inter-cohort priority: hbch-b1 (in fresh dept-b) > hbch-a2 (in penalized dept-a)")
		gomega.Expect(a2Phase2).To(gomega.BeNumerically(">", a1Phase2),
			"expected intra-cohort priority: fresh sibling hbch-a2 > past borrower hbch-a1 within dept-a")
	})

	// This case verifies Cohort subtree-quota isolation:
	//   hbci-root (1200m)
	//   ├── hbci-dept-a (0m own, 1200m subtree): hbci-a1 (200m), hbci-a2 (1000m)
	//   └── hbci-dept-b (0m own, 1200m subtree): hbci-b1 (1200m)
	// In phase 1, hbci-a1 runs 6 workers (6 * 200m = 1200m), borrowing 1000m
	// purely from its idle sibling hbci-a2 inside hbci-dept-a without exceeding
	// hbci-dept-a's 1200m subtree quota. As a result:
	//   - CQ hbci-a1 accrues historical borrowing (> 0),
	//   - Parent Cohort hbci-dept-a accrues ~zero historical borrowing.
	// In phase 2, all three queues saturate the 3600m cluster pool: hbci-dept-a
	// enters unpenalized against hbci-dept-b, while inside hbci-dept-a, hbci-a2
	// is prioritized over hbci-a1.
	ginkgo.It("isolates internal sub-cohort borrowing: sibling lending penalizes the CQ without penalizing the parent Cohort", func() {
		phase1 := envDuration("HBCI_PHASE1_SECONDS", 20*time.Second)
		phase2 := envDuration("HBCI_PHASE2_SECONDS", 40*time.Second)

		const (
			rootCohort  = "hbci-root"
			deptACohort = "hbci-dept-a"
			deptBCohort = "hbci-dept-b"
			flavorName  = "hbci-default"
			cqA1Name    = "hbci-a1"
			cqA2Name    = "hbci-a2"
			cqB1Name    = "hbci-b1"
		)

		ns := behavioral.CreateNamespaceFromPrefixWithLog(ctx, k8sClient, "hb-ciso-")
		ginkgo.DeferCleanup(func() {
			_ = behavioral.DeleteNamespace(ctx, k8sClient, ns)
		})

		flavor := utiltestingapi.MakeResourceFlavor(flavorName).Obj()
		gomega.Expect(k8sClient.Create(ctx, flavor)).To(gomega.Succeed())

		root := utiltestingapi.MakeCohort(rootCohort).
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas(flavorName).Resource(corev1.ResourceCPU, "1200m").Obj()).
			Obj()
		deptA := utiltestingapi.MakeCohort(deptACohort).Parent(kueue.CohortReference(rootCohort)).Obj()
		deptB := utiltestingapi.MakeCohort(deptBCohort).Parent(kueue.CohortReference(rootCohort)).Obj()
		gomega.Expect(k8sClient.Create(ctx, root)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, deptA)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, deptB)).To(gomega.Succeed())

		cqA1 := newCQNamedWithQuota(cqA1Name, deptACohort, flavorName, "200m")
		cqA2 := newCQNamedWithQuota(cqA2Name, deptACohort, flavorName, "1000m")
		cqB1 := newCQNamedWithQuota(cqB1Name, deptBCohort, flavorName, "1200m")
		gomega.Expect(k8sClient.Create(ctx, cqA1)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, cqA2)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, cqB1)).To(gomega.Succeed())
		behavioral.ExpectClusterQueuesToBeActive(ctx, k8sClient, cqA1, cqA2, cqB1)

		for _, name := range []string{cqA1Name, cqA2Name, cqB1Name} {
			lq := utiltestingapi.MakeLocalQueue(name, ns.Name).ClusterQueue(name).Obj()
			gomega.Expect(k8sClient.Create(ctx, lq)).To(gomega.Succeed())
		}

		ginkgo.DeferCleanup(func() {
			bg := context.Background()
			for _, o := range []client.Object{cqA1, cqA2, cqB1, deptA, deptB, root, flavor} {
				_ = k8sClient.Delete(bg, o, client.PropagationPolicy(metav1.DeletePropagationBackground))
			}
		})

		start := time.Now()
		phase1End := start.Add(phase1)
		deadline := start.Add(phase1 + phase2)

		var (
			samples []cohortSample
			mu      sync.Mutex
			wg      sync.WaitGroup
		)

		ginkgo.By(fmt.Sprintf("phase1=%s (hbci-a1 borrows 1000m internally from hbci-a2), phase2=%s (all queues saturate)", phase1, phase2))

		wg.Add(1)
		go pollCohortStatus(&wg, start, deadline, &samples, &mu, deptACohort, deptBCohort, cqA1Name, cqA2Name, cqB1Name, "")

		// Phase 1: exactly 6 workers on hbci-a1 (6 * 200m = 1200m <= dept-a subtree quota).
		for i := 0; i < 6; i++ {
			wg.Add(1)
			go runWorker(&wg, cqA1Name, ns.Name, start, deadline)
		}
		// Phase 2: additional demand on hbci-a1, hbci-a2, and hbci-b1 to saturate root.
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go runWorker(&wg, cqA1Name, ns.Name, phase1End, deadline)
		}
		for i := 0; i < 10; i++ {
			wg.Add(1)
			go runWorker(&wg, cqA2Name, ns.Name, phase1End, deadline)
		}
		for i := 0; i < slotsPerQueue; i++ {
			wg.Add(1)
			go runWorker(&wg, cqB1Name, ns.Name, phase1End, deadline)
		}

		wg.Wait()

		path, err := writeCohortIsolationHTML(samples, phase1.Seconds())
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(samples).NotTo(gomega.BeEmpty())

		var atP1End *cohortSample
		var maxP1CohortAHist float64
		for i := range samples {
			if samples[i].T < phase1.Seconds()-1 {
				if samples[i].ACohortHist > maxP1CohortAHist {
					maxP1CohortAHist = samples[i].ACohortHist
				}
			}
			if atP1End == nil && samples[i].T >= phase1.Seconds() {
				atP1End = &samples[i]
			}
		}
		gomega.Expect(atP1End).NotTo(gomega.BeNil())
		last := samples[len(samples)-1]
		a1Phase2 := last.A1CumCPU - atP1End.A1CumCPU
		a2Phase2 := last.A2CumCPU - atP1End.A2CumCPU
		aDeptPhase2 := last.ACumCPU - atP1End.ACumCPU
		bDeptPhase2 := last.BCumCPU - atP1End.BCumCPU

		ginkgo.GinkgoLogr.Info("internal sub-cohort borrowing isolation result",
			"path", path, "samples", len(samples),
			"a1HistAtP1End", atP1End.A1Hist,
			"maxP1CohortAHist", maxP1CohortAHist,
			"a1Phase2CPUSeconds", a1Phase2,
			"a2Phase2CPUSeconds", a2Phase2,
			"aDeptPhase2CPUSeconds", aDeptPhase2,
			"bDeptPhase2CPUSeconds", bDeptPhase2)

		gomega.Expect(atP1End.A1Hist).To(gomega.BeNumerically(">", 0.2),
			"expected CQ hbci-a1 to accrue historical borrowing from internal sibling lending")
		// A worker resubmits as soon as its Job completes, so job turnover can
		// briefly admit a 7th job that borrows from the root for one sample.
		gomega.Expect(maxP1CohortAHist).To(gomega.BeNumerically("<", 0.1*atP1End.A1Hist),
			"expected parent Cohort hbci-dept-a to accrue ~zero historical borrowing while within subtree quota")
		gomega.Expect(a2Phase2).To(gomega.BeNumerically(">", a1Phase2),
			"expected sibling hbci-a2 to out-allocate penalized hbci-a1 inside hbci-dept-a in phase 2")
	})

	// This case shows Cohort fairSharing.weight interacting with Cohort-level
	// historical borrowing:
	//   hbcw-root (2 CPU)
	//   ├── hbcw-dept-a (weight=2): hbcw-a1 (200m)
	//   └── hbcw-dept-b (weight=1): hbcw-b1 (200m)
	// In phase 1, weight-1 hbcw-dept-b borrows alone, accruing Cohort history.
	// In phase 2, weight-2 hbcw-dept-a joins: hbcw-dept-a gets an immediate
	// catch-up burst against penalized hbcw-dept-b and then settles around a
	// 2:1 borrowing ratio.
	ginkgo.It("combines Cohort fairSharing.weight with Cohort historical borrowing: weight-2 sub-cohort reclaims 2:1 share after weight-1 burst", func() {
		phase1 := envDuration("HBCW_PHASE1_SECONDS", 20*time.Second)
		phase2 := envDuration("HBCW_PHASE2_SECONDS", 40*time.Second)

		const (
			rootCohort  = "hbcw-root"
			deptACohort = "hbcw-dept-a"
			deptBCohort = "hbcw-dept-b"
			flavorName  = "hbcw-default"
			cqA1Name    = "hbcw-a1"
			cqB1Name    = "hbcw-b1"
		)

		ns := behavioral.CreateNamespaceFromPrefixWithLog(ctx, k8sClient, "hb-cweight-")
		ginkgo.DeferCleanup(func() {
			_ = behavioral.DeleteNamespace(ctx, k8sClient, ns)
		})

		flavor := utiltestingapi.MakeResourceFlavor(flavorName).Obj()
		gomega.Expect(k8sClient.Create(ctx, flavor)).To(gomega.Succeed())

		root := utiltestingapi.MakeCohort(rootCohort).
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas(flavorName).Resource(corev1.ResourceCPU, cohortCPU).Obj()).
			Obj()
		deptA := utiltestingapi.MakeCohort(deptACohort).
			Parent(kueue.CohortReference(rootCohort)).
			FairWeight(resource.MustParse("2")).
			Obj()
		deptB := utiltestingapi.MakeCohort(deptBCohort).
			Parent(kueue.CohortReference(rootCohort)).
			FairWeight(resource.MustParse("1")).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, root)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, deptA)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, deptB)).To(gomega.Succeed())

		cqA1 := newCQNamedWithQuota(cqA1Name, deptACohort, flavorName, cqCPU)
		cqB1 := newCQNamedWithQuota(cqB1Name, deptBCohort, flavorName, cqCPU)
		gomega.Expect(k8sClient.Create(ctx, cqA1)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Create(ctx, cqB1)).To(gomega.Succeed())
		behavioral.ExpectClusterQueuesToBeActive(ctx, k8sClient, cqA1, cqB1)

		for _, name := range []string{cqA1Name, cqB1Name} {
			lq := utiltestingapi.MakeLocalQueue(name, ns.Name).ClusterQueue(name).Obj()
			gomega.Expect(k8sClient.Create(ctx, lq)).To(gomega.Succeed())
		}

		ginkgo.DeferCleanup(func() {
			bg := context.Background()
			for _, o := range []client.Object{cqA1, cqB1, deptA, deptB, root, flavor} {
				_ = k8sClient.Delete(bg, o, client.PropagationPolicy(metav1.DeletePropagationBackground))
			}
		})

		start := time.Now()
		phase1End := start.Add(phase1)
		deadline := start.Add(phase1 + phase2)

		var (
			samples []cohortSample
			mu      sync.Mutex
			wg      sync.WaitGroup
		)

		ginkgo.By(fmt.Sprintf("phase1=%s (weight-1 dept-b bursts alone), phase2=%s (weight-2 dept-a joins)", phase1, phase2))

		wg.Add(1)
		go pollCohortStatus(&wg, start, deadline, &samples, &mu, deptACohort, deptBCohort, cqA1Name, "", cqB1Name, "")

		for i := 0; i < slotsPerQueue; i++ {
			wg.Add(1)
			go runWorker(&wg, cqB1Name, ns.Name, start, deadline)
			wg.Add(1)
			go runWorker(&wg, cqA1Name, ns.Name, phase1End, deadline)
		}

		wg.Wait()

		path, err := writeCohortWeightsHTML(samples, phase1.Seconds())
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(samples).NotTo(gomega.BeEmpty())

		var atP1End *cohortSample
		for i := range samples {
			if samples[i].T >= phase1.Seconds() {
				atP1End = &samples[i]
				break
			}
		}
		gomega.Expect(atP1End).NotTo(gomega.BeNil())
		last := samples[len(samples)-1]
		aPhase2 := last.ACumCPU - atP1End.ACumCPU
		bPhase2 := last.BCumCPU - atP1End.BCumCPU

		ginkgo.GinkgoLogr.Info("weighted cohorts result in phase 2",
			"path", path, "samples", len(samples),
			"bCohortHistAtP1End", atP1End.BCohortHist,
			"aPhase2CPUSeconds", aPhase2,
			"bPhase2CPUSeconds", bPhase2)

		gomega.Expect(atP1End.BCohortHist).To(gomega.BeNumerically(">", 0.5),
			"expected weight-1 dept-b Cohort to carry historical borrowing into phase 2")
		gomega.Expect(aPhase2).To(gomega.BeNumerically(">", 1.5*bPhase2),
			"expected weight-2 dept-a Cohort to receive >1.5x capacity of penalized weight-1 dept-b in phase 2")
	})
})

func newCQ(name string) *kueue.ClusterQueue {
	return newCQNamed(name, cohortName, "hb-default")
}

func newCQNamed(name, cohort, flavor string) *kueue.ClusterQueue {
	return newCQNamedWithQuota(name, cohort, flavor, cqCPU)
}

func newCQNamedWithQuota(name, cohort, flavor, quota string) *kueue.ClusterQueue {
	return utiltestingapi.MakeClusterQueue(name).
		Cohort(kueue.CohortReference(cohort)).
		ResourceGroup(*utiltestingapi.MakeFlavorQuotas(flavor).Resource(corev1.ResourceCPU, quota).Obj()).
		// Enable fair-sharing preemption so a queue with a higher (worse) share
		// actively reclaims borrowed capacity from cohort peers, instead of
		// waiting for their workloads to finish naturally.
		Preemption(kueue.ClusterQueuePreemption{
			ReclaimWithinCohort: kueue.PreemptionPolicyAny,
			WithinClusterQueue:  kueue.PreemptionPolicyLowerPriority,
		}).
		Obj()
}

// runWorker keeps one job in flight at a time for the given LocalQueue: it
// creates a job, waits until Kueue admits it (unsuspends), lets it "run" for a
// random 2-5s, then deletes it to free quota. Repeats until the deadline.
func runWorker(wg *sync.WaitGroup, lqName, nsName string, startAt, deadline time.Time) {
	defer wg.Done()
	defer ginkgo.GinkgoRecover()

	if d := time.Until(startAt); d > 0 {
		select {
		case <-ctx.Done():
			return
		case <-time.After(d):
		}
	}

	for time.Now().Before(deadline) && ctx.Err() == nil {
		job := testingjob.MakeJob("", nsName).
			GeneratedName(lqName+"-").
			Queue(kueue.LocalQueueName(lqName)).
			Image(e2e.GetAgnHostImage(), e2e.BehaviorWaitForDeletion).
			RequestAndLimit(corev1.ResourceCPU, jobCPU).
			TerminationGracePeriod(1).
			BackoffLimit(0).
			Suspend(true).
			Obj()
		if err := k8sClient.Create(ctx, job); err != nil {
			time.Sleep(time.Second)
			continue
		}

		waitUntilAdmitted(job, deadline)

		run := time.Duration(minRunSeconds+rand.Intn(maxRunSeconds-minRunSeconds+1)) * time.Second
		if rem := time.Until(deadline); rem < run {
			run = rem
		}
		if run > 0 {
			select {
			case <-ctx.Done():
			case <-time.After(run):
			}
		}

		// Use a background context so the job is always cleaned up, even once the
		// spec context is done.
		_ = k8sClient.Delete(context.Background(), job, client.PropagationPolicy(metav1.DeletePropagationBackground))
	}
}

// waitUntilAdmitted polls until Kueue unsuspends the job (admission) or the
// deadline passes.
func waitUntilAdmitted(job *batchv1.Job, deadline time.Time) {
	key := client.ObjectKeyFromObject(job)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		cur := &batchv1.Job{}
		if err := k8sClient.Get(ctx, key, cur); err == nil {
			if cur.Spec.Suspend != nil && !*cur.Spec.Suspend {
				return
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func pollStatus(wg *sync.WaitGroup, start, deadline time.Time, out *[]sample, mu *sync.Mutex, aName, bName string) {
	defer wg.Done()
	defer ginkgo.GinkgoRecover()

	jobCores := cpuCores(jobCPU)
	prev := start
	var aCum, bCum float64

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			if now.After(deadline) {
				return
			}
			aRes, aHist, aShare := readCQ(aName)
			bRes, bHist, bShare := readCQ(bName)
			// Integrate instantaneous usage (reserving workloads * cpu/job) over
			// the elapsed interval to accumulate cpu-seconds per queue.
			dt := now.Sub(prev).Seconds()
			prev = now
			aCum += float64(aRes) * jobCores * dt
			bCum += float64(bRes) * jobCores * dt
			mu.Lock()
			*out = append(*out, sample{
				T:          now.Sub(start).Seconds(),
				AReserving: aRes, BReserving: bRes,
				AHist: aHist, BHist: bHist,
				AShare: aShare, BShare: bShare,
				ACumCPU: aCum, BCumCPU: bCum,
			})
			mu.Unlock()
		}
	}
}

// readCQ reads the live, prioritization-relevant signals from a ClusterQueue's
// status: instantaneous reserving workloads, the decayed historical borrowing
// EMA (cpu cores), and the weighted share that drives admission ordering.
func readCQ(name string) (reserving int, histCPU float64, share int64) {
	cq := &kueue.ClusterQueue{}
	if err := k8sClient.Get(ctx, client.ObjectKey{Name: name}, cq); err != nil {
		return 0, 0, 0
	}
	reserving = int(cq.Status.ReservingWorkloads)
	if fs := cq.Status.FairSharing; fs != nil {
		share = fs.WeightedShare
		if hb := fs.HistoricalBorrowingStatus; hb != nil {
			if q, ok := hb.BorrowedResources[corev1.ResourceCPU]; ok {
				histCPU = q.AsApproximateFloat64()
			}
		}
	}
	return reserving, histCPU, share
}

// cohortSample records polled Cohort-level and child ClusterQueue-level status
// for hierarchical Cohort e2e visualizations.
type cohortSample struct {
	T            float64 `json:"t"`
	A1Reserving  int     `json:"a1Reserving"`
	A2Reserving  int     `json:"a2Reserving"`
	B1Reserving  int     `json:"b1Reserving"`
	B2Reserving  int     `json:"b2Reserving"`
	AReserving   int     `json:"aReserving"`
	BReserving   int     `json:"bReserving"`
	A1Hist       float64 `json:"a1Hist"`
	A2Hist       float64 `json:"a2Hist"`
	B1Hist       float64 `json:"b1Hist"`
	B2Hist       float64 `json:"b2Hist"`
	ACohortHist  float64 `json:"aCohortHist"`
	BCohortHist  float64 `json:"bCohortHist"`
	ACohortShare int64   `json:"aCohortShare"`
	BCohortShare int64   `json:"bCohortShare"`
	A1CumCPU     float64 `json:"a1Cum"`
	A2CumCPU     float64 `json:"a2Cum"`
	ACumCPU      float64 `json:"aCum"`
	BCumCPU      float64 `json:"bCum"`
}

func readCohort(name string) (histCPU float64, share int64) {
	cohort := &kueue.Cohort{}
	if err := k8sClient.Get(ctx, client.ObjectKey{Name: name}, cohort); err != nil {
		return 0, 0
	}
	if fs := cohort.Status.FairSharing; fs != nil {
		share = fs.WeightedShare
		if hb := fs.HistoricalBorrowingStatus; hb != nil {
			if q, ok := hb.BorrowedResources[corev1.ResourceCPU]; ok {
				histCPU = q.AsApproximateFloat64()
			}
		}
	}
	return histCPU, share
}

func pollCohortStatus(
	wg *sync.WaitGroup,
	start, deadline time.Time,
	out *[]cohortSample,
	mu *sync.Mutex,
	cohortA, cohortB, cqA1, cqA2, cqB1, cqB2 string,
) {
	defer wg.Done()
	defer ginkgo.GinkgoRecover()

	jobCores := cpuCores(jobCPU)
	prev := start
	var a1Cum, a2Cum, aCum, bCum float64

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			if now.After(deadline) {
				return
			}
			a1Res, a1Hist, _ := readCQ(cqA1)
			var a2Res int
			var a2Hist float64
			if cqA2 != "" {
				a2Res, a2Hist, _ = readCQ(cqA2)
			}
			b1Res, b1Hist, _ := readCQ(cqB1)
			var b2Res int
			var b2Hist float64
			if cqB2 != "" {
				b2Res, b2Hist, _ = readCQ(cqB2)
			}
			aCohortHist, aCohortShare := readCohort(cohortA)
			bCohortHist, bCohortShare := readCohort(cohortB)

			aRes := a1Res + a2Res
			bRes := b1Res + b2Res
			dt := now.Sub(prev).Seconds()
			prev = now
			a1Cum += float64(a1Res) * jobCores * dt
			a2Cum += float64(a2Res) * jobCores * dt
			aCum += float64(aRes) * jobCores * dt
			bCum += float64(bRes) * jobCores * dt

			mu.Lock()
			*out = append(*out, cohortSample{
				T:            now.Sub(start).Seconds(),
				A1Reserving:  a1Res,
				A2Reserving:  a2Res,
				B1Reserving:  b1Res,
				B2Reserving:  b2Res,
				AReserving:   aRes,
				BReserving:   bRes,
				A1Hist:       a1Hist,
				A2Hist:       a2Hist,
				B1Hist:       b1Hist,
				B2Hist:       b2Hist,
				ACohortHist:  aCohortHist,
				BCohortHist:  bCohortHist,
				ACohortShare: aCohortShare,
				BCohortShare: bCohortShare,
				A1CumCPU:     a1Cum,
				A2CumCPU:     a2Cum,
				ACumCPU:      aCum,
				BCumCPU:      bCum,
			})
			mu.Unlock()
		}
	}
}

func writeCohortHandoffHTML(samples []cohortSample, phase1Seconds float64) (string, error) {
	return writeChart("historical-borrowing-cohort-handoff", cohortHandoffTemplate, samples, "__PHASE1__", secs(phase1Seconds))
}

func writeCohortRecencyHTML(samples []cohortSample, p1Seconds, p2Seconds float64) (string, error) {
	return writeChart("historical-borrowing-cohort-recency", cohortRecencyTemplate, samples,
		"__PHASES__", fmt.Sprintf("[%s,%s]", secs(p1Seconds), secs(p2Seconds)))
}

func writeCohortHierarchyHTML(samples []cohortSample, phase1Seconds float64) (string, error) {
	return writeChart("historical-borrowing-cohort-hierarchy", cohortHierarchyTemplate, samples, "__PHASE1__", secs(phase1Seconds))
}

func writeCohortIsolationHTML(samples []cohortSample, phase1Seconds float64) (string, error) {
	return writeChart("historical-borrowing-cohort-isolation", cohortIsolationTemplate, samples, "__PHASE1__", secs(phase1Seconds))
}

func writeCohortWeightsHTML(samples []cohortSample, phase1Seconds float64) (string, error) {
	return writeChart("historical-borrowing-cohort-weights", cohortWeightsTemplate, samples, "__PHASE1__", secs(phase1Seconds))
}

const cohortIsolationTemplate = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Historical Borrowing: Internal Sub-Cohort Borrowing Isolation</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
<style>
  body { font-family: system-ui, sans-serif; margin: 24px; color: #222; }
  .chart { max-width: 1000px; margin: 0 0 40px; }
  p { max-width: 1000px; }
</style>
</head>
<body>
<h1>Internal Sub-Cohort Lending Isolation</h1>
<p>In phase 1 (left of the dashed line), <b>hbci-a1</b> (200m quota) borrows 1000m
purely from its idle sibling <b>hbci-a2</b> (1000m quota) inside sub-cohort
<b>hbci-dept-a</b> (1200m subtree quota). Notice <b>hbci-a1</b> accrues CQ-level
history while <b>hbci-dept-a</b> stays at ~<b>0</b> Cohort-level history.
In phase 2, all queues saturate the root cohort: <b>hbci-dept-a</b> competes on
equal footing with <b>hbci-dept-b</b>, while inside <b>hbci-dept-a</b>,
<b>hbci-a2</b> is prioritized over <b>hbci-a1</b>.</p>
<div class="chart" id="vsBox" hidden><canvas id="vs"></canvas></div>
<div class="chart"><canvas id="cohortHist"></canvas></div>
<div class="chart"><canvas id="cqHist"></canvas></div>
<div class="chart"><canvas id="res"></canvas></div>
<div class="chart"><canvas id="cum"></canvas></div>
<script>
const DATA = __DATA__;
const PHASE1 = __PHASE1__;
const labels = DATA.map(d => d.t.toFixed(0));
const pt = { pointRadius: 0, borderWidth: 2, tension: 0.2 };
const BASELINE = __BASELINE__;
const vs = (label, key, color) => !BASELINE ? [] : [
  { label: label + ' with historical borrowing', data: DATA.map(d => d[key]), borderColor: color, ...pt },
  { label: label + ' with plain DRS', data: BASELINE.map(d => d[key]), borderColor: color, borderDash: [6, 4], ...pt }
];
function mkVs(series) {
  if (!BASELINE) return;
  document.getElementById('vsBox').hidden = false;
  mk('vs', 'Total CPU consumed: historical borrowing (solid) vs plain DRS (dashed)', 'CPU-seconds',
    ['The same scenario run twice. The dashed run sets borrowingHistoryWeight: 0, so admission is ordered by current borrowing only.',
     'Where the lines of the same color diverge, historical borrowing changed who got the capacity.'], series);
}
const phaseLine = {
  id: 'phaseLine',
  afterDraw(chart) {
    const idx = labels.findIndex(l => Number(l) >= PHASE1);
    if (idx < 0) return;
    const px = chart.scales.x.getPixelForValue(idx);
    const c = chart.ctx, a = chart.chartArea;
    c.save();
    c.strokeStyle = '#888';
    c.setLineDash([5, 5]);
    c.beginPath();
    c.moveTo(px, a.top);
    c.lineTo(px, a.bottom);
    c.stroke();
    c.fillStyle = '#666';
    c.fillText('phase 1', a.left + 4, a.top + 12);
    c.fillText('phase 2', px + 4, a.top + 12);
    c.restore();
  }
};
function mk(id, title, yLabel, note, series) {
  new Chart(document.getElementById(id), {
    type: 'line',
    data: { labels: labels, datasets: series },
    options: {
      responsive: true,
      interaction: { intersect: false, mode: 'index' },
      plugins: {
        title: { display: true, text: title, font: { size: 15 } },
        subtitle: { display: true, text: note, padding: { bottom: 8 } }
      },
      scales: {
        x: { title: { display: true, text: 'time since test start (seconds)' } },
        y: { title: { display: true, text: yLabel }, beginAtZero: true }
      }
    },
    plugins: [phaseLine]
  });
}
mk('cohortHist', 'Remembered borrowing per sub-cohort (Cohort historical borrowing)', 'CPU cores',
  'Stays ~0 in phase 1: a1 borrowing from its sibling a2 inside dept-a does not count against dept-a in the root Cohort.', [
  { label: 'Cohort hbci-dept-a', data: DATA.map(d => d.aCohortHist), borderColor: '#d62728', ...pt },
  { label: 'Cohort hbci-dept-b', data: DATA.map(d => d.bCohortHist), borderColor: '#1f77b4', ...pt }
]);
mk('cqHist', 'Remembered borrowing per ClusterQueue (ClusterQueue historical borrowing)', 'CPU cores',
  'Decaying average of CPU each queue borrowed beyond its own quota. Ranks queues inside the same sub-cohort; higher = penalized.', [
  { label: 'CQ hbci-a1 (200m nominal, borrows internally in phase 1)', data: DATA.map(d => d.a1Hist), borderColor: '#d62728', ...pt },
  { label: 'CQ hbci-a2 (1000m nominal, joins phase 2)', data: DATA.map(d => d.a2Hist), borderColor: '#ff7f0e', ...pt },
  { label: 'CQ hbci-b1 (1200m nominal, joins phase 2)', data: DATA.map(d => d.b1Hist), borderColor: '#1f77b4', ...pt }
]);
mk('res', 'Admitted jobs per ClusterQueue (what each queue actually gets)', 'running jobs (0.2 CPU each)',
  '18 jobs fill the whole root Cohort (3.6 CPU). This is the outcome the other charts explain.', [
  { label: 'CQ hbci-a1', data: DATA.map(d => d.a1Reserving), borderColor: '#d62728', ...pt },
  { label: 'CQ hbci-a2', data: DATA.map(d => d.a2Reserving), borderColor: '#ff7f0e', ...pt },
  { label: 'CQ hbci-b1', data: DATA.map(d => d.b1Reserving), borderColor: '#1f77b4', ...pt }
]);
mk('cum', 'Total CPU consumed since the test started (cumulative usage)', 'CPU-seconds',
  'Running total of admitted jobs × 0.2 CPU × time, measured by the test (not reported by Kueue).', [
  { label: 'Cohort hbci-dept-a (a1+a2)', data: DATA.map(d => d.aCum), borderColor: '#d62728', ...pt },
  { label: 'Cohort hbci-dept-b (b1)', data: DATA.map(d => d.bCum), borderColor: '#1f77b4', ...pt },
  { label: 'CQ hbci-a1', data: DATA.map(d => d.a1Cum), borderColor: '#d62728', borderDash: [4, 4], ...pt },
  { label: 'CQ hbci-a2', data: DATA.map(d => d.a2Cum), borderColor: '#ff7f0e', borderDash: [4, 4], ...pt }
]);
mkVs([
  ...vs('CQ hbci-a1', 'a1Cum', '#d62728'),
  ...vs('CQ hbci-a2', 'a2Cum', '#ff7f0e'),
  ...vs('CQ hbci-b1', 'bCum', '#1f77b4')
]);
</script>
</body>
</html>
`

const cohortWeightsTemplate = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Historical Borrowing: Weighted Sub-Cohorts (2:1)</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
<style>
  body { font-family: system-ui, sans-serif; margin: 24px; color: #222; }
  .chart { max-width: 1000px; margin: 0 0 40px; }
  p { max-width: 1000px; }
</style>
</head>
<body>
<h1>Weighted Sub-Cohorts (fairSharing.weight 2 vs 1)</h1>
<p>In phase 1 (left of the dashed line), weight-1 sub-cohort <b>hbcw-dept-b</b>
borrows alone, accruing Cohort-level history. In phase 2, weight-2 sub-cohort
<b>hbcw-dept-a</b> joins: <b>hbcw-dept-a</b> receives an initial catch-up burst
against penalized <b>hbcw-dept-b</b> and then sustains ~2x the borrowed capacity
of <b>hbcw-dept-b</b>.</p>
<div class="chart" id="vsBox" hidden><canvas id="vs"></canvas></div>
<div class="chart"><canvas id="cohortHist"></canvas></div>
<div class="chart"><canvas id="cohortShare"></canvas></div>
<div class="chart"><canvas id="res"></canvas></div>
<div class="chart"><canvas id="cum"></canvas></div>
<script>
const DATA = __DATA__;
const PHASE1 = __PHASE1__;
const labels = DATA.map(d => d.t.toFixed(0));
const pt = { pointRadius: 0, borderWidth: 2, tension: 0.2 };
const BASELINE = __BASELINE__;
const vs = (label, key, color) => !BASELINE ? [] : [
  { label: label + ' with historical borrowing', data: DATA.map(d => d[key]), borderColor: color, ...pt },
  { label: label + ' with plain DRS', data: BASELINE.map(d => d[key]), borderColor: color, borderDash: [6, 4], ...pt }
];
function mkVs(series) {
  if (!BASELINE) return;
  document.getElementById('vsBox').hidden = false;
  mk('vs', 'Total CPU consumed: historical borrowing (solid) vs plain DRS (dashed)', 'CPU-seconds',
    ['The same scenario run twice. The dashed run sets borrowingHistoryWeight: 0, so admission is ordered by current borrowing only.',
     'Where the lines of the same color diverge, historical borrowing changed who got the capacity.'], series);
}
const phaseLine = {
  id: 'phaseLine',
  afterDraw(chart) {
    const idx = labels.findIndex(l => Number(l) >= PHASE1);
    if (idx < 0) return;
    const px = chart.scales.x.getPixelForValue(idx);
    const c = chart.ctx, a = chart.chartArea;
    c.save();
    c.strokeStyle = '#888';
    c.setLineDash([5, 5]);
    c.beginPath();
    c.moveTo(px, a.top);
    c.lineTo(px, a.bottom);
    c.stroke();
    c.fillStyle = '#666';
    c.fillText('phase 1', a.left + 4, a.top + 12);
    c.fillText('phase 2', px + 4, a.top + 12);
    c.restore();
  }
};
function mk(id, title, yLabel, note, series) {
  new Chart(document.getElementById(id), {
    type: 'line',
    data: { labels: labels, datasets: series },
    options: {
      responsive: true,
      interaction: { intersect: false, mode: 'index' },
      plugins: {
        title: { display: true, text: title, font: { size: 15 } },
        subtitle: { display: true, text: note, padding: { bottom: 8 } }
      },
      scales: {
        x: { title: { display: true, text: 'time since test start (seconds)' } },
        y: { title: { display: true, text: yLabel }, beginAtZero: true }
      }
    },
    plugins: [phaseLine]
  });
}
mk('cohortHist', 'Remembered borrowing per sub-cohort (Cohort historical borrowing)', 'CPU cores',
  'Decaying average of CPU the whole sub-cohort borrowed from the root Cohort. Higher = penalized against the peer sub-cohort.', [
  { label: 'Cohort hbcw-dept-a (weight=2)', data: DATA.map(d => d.aCohortHist), borderColor: '#1f77b4', ...pt },
  { label: 'Cohort hbcw-dept-b (weight=1)', data: DATA.map(d => d.bCohortHist), borderColor: '#d62728', ...pt }
]);
mk('cohortShare', 'Sub-cohort fair-sharing score (Cohort weighted share)', 'score (per-mille of lendable CPU)',
  'Effective borrowing ÷ lendable CPU × 1000 ÷ fairSharing.weight, so weight 2 holds twice the borrowing at the same score. Lower is admitted first.', [
  { label: 'Cohort hbcw-dept-a (weight=2)', data: DATA.map(d => d.aCohortShare), borderColor: '#1f77b4', ...pt },
  { label: 'Cohort hbcw-dept-b (weight=1)', data: DATA.map(d => d.bCohortShare), borderColor: '#d62728', ...pt }
]);
mk('res', 'Admitted jobs per sub-cohort (what each sub-cohort actually gets)', 'running jobs (0.2 CPU each)',
  '12 jobs fill the whole root Cohort (2.4 CPU). In phase 2 the weight-2 sub-cohort should settle at about twice the other.', [
  { label: 'Cohort hbcw-dept-a (weight=2)', data: DATA.map(d => d.aReserving), borderColor: '#1f77b4', ...pt },
  { label: 'Cohort hbcw-dept-b (weight=1)', data: DATA.map(d => d.bReserving), borderColor: '#d62728', ...pt }
]);
mk('cum', 'Total CPU consumed since the test started, per sub-cohort (cumulative usage)', 'CPU-seconds',
  'Running total of admitted jobs × 0.2 CPU × time, measured by the test (not reported by Kueue).', [
  { label: 'Cohort hbcw-dept-a (weight=2)', data: DATA.map(d => d.aCum), borderColor: '#1f77b4', ...pt },
  { label: 'Cohort hbcw-dept-b (weight=1)', data: DATA.map(d => d.bCum), borderColor: '#d62728', ...pt }
]);
mkVs([
  ...vs('Cohort hbcw-dept-a (weight=2)', 'aCum', '#1f77b4'),
  ...vs('Cohort hbcw-dept-b (weight=1)', 'bCum', '#d62728')
]);
</script>
</body>
</html>
`

const cohortHierarchyTemplate = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Historical Borrowing: Two-level Cohort + ClusterQueue ranking</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
<style>
  body { font-family: system-ui, sans-serif; margin: 24px; color: #222; }
  .chart { max-width: 1000px; margin: 0 0 40px; }
  p { max-width: 1000px; }
</style>
</head>
<body>
<h1>Two-Level Historical Borrowing: Inter-Cohort &amp; Intra-Cohort Ranking</h1>
<p>In phase 1 (left of the dashed line), <b>hbch-a1</b> inside <b>hbch-dept-a</b>
borrows alone. In phase 2, all three queues (<b>hbch-a1</b>, sibling <b>hbch-a2</b>,
and peer cohort queue <b>hbch-b1</b>) compete simultaneously:
<b>hbch-b1 &gt; hbch-a2 &gt; hbch-a1</b>.</p>
<div class="chart" id="vsBox" hidden><canvas id="vs"></canvas></div>
<div class="chart"><canvas id="cohortHist"></canvas></div>
<div class="chart"><canvas id="cqHist"></canvas></div>
<div class="chart"><canvas id="res"></canvas></div>
<div class="chart"><canvas id="cum"></canvas></div>
<script>
const DATA = __DATA__;
const PHASE1 = __PHASE1__;
const labels = DATA.map(d => d.t.toFixed(0));
const pt = { pointRadius: 0, borderWidth: 2, tension: 0.2 };
const BASELINE = __BASELINE__;
const vs = (label, key, color) => !BASELINE ? [] : [
  { label: label + ' with historical borrowing', data: DATA.map(d => d[key]), borderColor: color, ...pt },
  { label: label + ' with plain DRS', data: BASELINE.map(d => d[key]), borderColor: color, borderDash: [6, 4], ...pt }
];
function mkVs(series) {
  if (!BASELINE) return;
  document.getElementById('vsBox').hidden = false;
  mk('vs', 'Total CPU consumed: historical borrowing (solid) vs plain DRS (dashed)', 'CPU-seconds',
    ['The same scenario run twice. The dashed run sets borrowingHistoryWeight: 0, so admission is ordered by current borrowing only.',
     'Where the lines of the same color diverge, historical borrowing changed who got the capacity.'], series);
}
const phaseLine = {
  id: 'phaseLine',
  afterDraw(chart) {
    const idx = labels.findIndex(l => Number(l) >= PHASE1);
    if (idx < 0) return;
    const px = chart.scales.x.getPixelForValue(idx);
    const c = chart.ctx, a = chart.chartArea;
    c.save();
    c.strokeStyle = '#888';
    c.setLineDash([5, 5]);
    c.beginPath();
    c.moveTo(px, a.top);
    c.lineTo(px, a.bottom);
    c.stroke();
    c.fillStyle = '#666';
    c.fillText('phase 1', a.left + 4, a.top + 12);
    c.fillText('phase 2', px + 4, a.top + 12);
    c.restore();
  }
};
function mk(id, title, yLabel, note, series) {
  new Chart(document.getElementById(id), {
    type: 'line',
    data: { labels: labels, datasets: series },
    options: {
      responsive: true,
      interaction: { intersect: false, mode: 'index' },
      plugins: {
        title: { display: true, text: title, font: { size: 15 } },
        subtitle: { display: true, text: note, padding: { bottom: 8 } }
      },
      scales: {
        x: { title: { display: true, text: 'time since test start (seconds)' } },
        y: { title: { display: true, text: yLabel }, beginAtZero: true }
      }
    },
    plugins: [phaseLine]
  });
}
mk('cohortHist', 'Remembered borrowing per sub-cohort (Cohort historical borrowing)', 'CPU cores',
  'Decaying average of CPU the whole sub-cohort borrowed from the root Cohort. Higher = penalized against the peer sub-cohort.', [
  { label: 'Cohort hbch-dept-a', data: DATA.map(d => d.aCohortHist), borderColor: '#d62728', ...pt },
  { label: 'Cohort hbch-dept-b', data: DATA.map(d => d.bCohortHist), borderColor: '#1f77b4', ...pt }
]);
mk('cqHist', 'Remembered borrowing per ClusterQueue (ClusterQueue historical borrowing)', 'CPU cores',
  'Decaying average of CPU each queue borrowed beyond its own quota. Ranks queues inside the same sub-cohort; higher = penalized.', [
  { label: 'CQ hbch-a1 (phase 1+2)', data: DATA.map(d => d.a1Hist), borderColor: '#d62728', ...pt },
  { label: 'CQ hbch-a2 (phase 2 fresh sibling)', data: DATA.map(d => d.a2Hist), borderColor: '#ff7f0e', ...pt },
  { label: 'CQ hbch-b1 (phase 2 peer cohort)', data: DATA.map(d => d.b1Hist), borderColor: '#1f77b4', ...pt }
]);
mk('res', 'Admitted jobs per ClusterQueue (what each queue actually gets)', 'running jobs (0.2 CPU each)',
  '12 jobs fill the whole root Cohort (2.4 CPU). This is the outcome the other charts explain.', [
  { label: 'CQ hbch-a1', data: DATA.map(d => d.a1Reserving), borderColor: '#d62728', ...pt },
  { label: 'CQ hbch-a2', data: DATA.map(d => d.a2Reserving), borderColor: '#ff7f0e', ...pt },
  { label: 'CQ hbch-b1', data: DATA.map(d => d.b1Reserving), borderColor: '#1f77b4', ...pt }
]);
mk('cum', 'Total CPU consumed since the test started, per ClusterQueue (cumulative usage)', 'CPU-seconds',
  'Running total of admitted jobs × 0.2 CPU × time, measured by the test (not reported by Kueue).', [
  { label: 'CQ hbch-a1', data: DATA.map(d => d.a1Cum), borderColor: '#d62728', ...pt },
  { label: 'CQ hbch-a2', data: DATA.map(d => d.a2Cum), borderColor: '#ff7f0e', ...pt },
  { label: 'CQ hbch-b1', data: DATA.map(d => d.bCum), borderColor: '#1f77b4', ...pt }
]);
mkVs([
  ...vs('CQ hbch-a1', 'a1Cum', '#d62728'),
  ...vs('CQ hbch-a2', 'a2Cum', '#ff7f0e'),
  ...vs('CQ hbch-b1', 'bCum', '#1f77b4')
]);
</script>
</body>
</html>
`

const cohortHandoffTemplate = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Historical Borrowing: Cohort-level sibling handoff</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
<style>
  body { font-family: system-ui, sans-serif; margin: 24px; color: #222; }
  .chart { max-width: 1000px; margin: 0 0 40px; }
  p { max-width: 1000px; }
</style>
</head>
<body>
<h1>Cohort-level Historical Borrowing: Sibling Queue Handoff</h1>
<p>In phase 1 (left of the dashed line), <b>hbc-a1</b> inside sub-cohort <b>hbc-dept-a</b>
borrows alone. In phase 2, <b>hbc-a1</b> stops completely and a brand-new sibling
queue <b>hbc-a2</b> (with zero queue-level history) competes against <b>hbc-b1</b>
in peer sub-cohort <b>hbc-dept-b</b>. Because parent Cohort <b>hbc-dept-a</b>
retains the historical borrowing penalty, <b>hbc-b1</b> is prioritized over <b>hbc-a2</b>.</p>
<div class="chart" id="vsBox" hidden><canvas id="vs"></canvas></div>
<div class="chart"><canvas id="cohortHist"></canvas></div>
<div class="chart"><canvas id="cqHist"></canvas></div>
<div class="chart"><canvas id="cohortShare"></canvas></div>
<div class="chart"><canvas id="res"></canvas></div>
<div class="chart"><canvas id="cum"></canvas></div>
<script>
const DATA = __DATA__;
const PHASE1 = __PHASE1__;
const labels = DATA.map(d => d.t.toFixed(0));
const pt = { pointRadius: 0, borderWidth: 2, tension: 0.2 };
const BASELINE = __BASELINE__;
const vs = (label, key, color) => !BASELINE ? [] : [
  { label: label + ' with historical borrowing', data: DATA.map(d => d[key]), borderColor: color, ...pt },
  { label: label + ' with plain DRS', data: BASELINE.map(d => d[key]), borderColor: color, borderDash: [6, 4], ...pt }
];
function mkVs(series) {
  if (!BASELINE) return;
  document.getElementById('vsBox').hidden = false;
  mk('vs', 'Total CPU consumed: historical borrowing (solid) vs plain DRS (dashed)', 'CPU-seconds',
    ['The same scenario run twice. The dashed run sets borrowingHistoryWeight: 0, so admission is ordered by current borrowing only.',
     'Where the lines of the same color diverge, historical borrowing changed who got the capacity.'], series);
}
const phaseLine = {
  id: 'phaseLine',
  afterDraw(chart) {
    const idx = labels.findIndex(l => Number(l) >= PHASE1);
    if (idx < 0) return;
    const px = chart.scales.x.getPixelForValue(idx);
    const c = chart.ctx, a = chart.chartArea;
    c.save();
    c.strokeStyle = '#888';
    c.setLineDash([5, 5]);
    c.beginPath();
    c.moveTo(px, a.top);
    c.lineTo(px, a.bottom);
    c.stroke();
    c.fillStyle = '#666';
    c.fillText('phase 1', a.left + 4, a.top + 12);
    c.fillText('phase 2', px + 4, a.top + 12);
    c.restore();
  }
};
function mk(id, title, yLabel, note, series) {
  new Chart(document.getElementById(id), {
    type: 'line',
    data: { labels: labels, datasets: series },
    options: {
      responsive: true,
      interaction: { intersect: false, mode: 'index' },
      plugins: {
        title: { display: true, text: title, font: { size: 15 } },
        subtitle: { display: true, text: note, padding: { bottom: 8 } }
      },
      scales: {
        x: { title: { display: true, text: 'time since test start (seconds)' } },
        y: { title: { display: true, text: yLabel }, beginAtZero: true }
      }
    },
    plugins: [phaseLine]
  });
}
mk('cohortHist', 'Remembered borrowing per sub-cohort (Cohort historical borrowing)', 'CPU cores',
  'Decaying average of CPU the whole sub-cohort borrowed from the root Cohort. Higher = penalized against the peer sub-cohort.', [
  { label: 'Cohort hbc-dept-a', data: DATA.map(d => d.aCohortHist), borderColor: '#d62728', ...pt },
  { label: 'Cohort hbc-dept-b', data: DATA.map(d => d.bCohortHist), borderColor: '#1f77b4', ...pt }
]);
mk('cqHist', 'Remembered borrowing per ClusterQueue (ClusterQueue historical borrowing)', 'CPU cores',
  'Decaying average of CPU each queue borrowed beyond its own quota. Ranks queues inside the same sub-cohort; higher = penalized.', [
  { label: 'CQ hbc-a1 (phase 1)', data: DATA.map(d => d.a1Hist), borderColor: '#ff7f0e', ...pt },
  { label: 'CQ hbc-a2 (phase 2)', data: DATA.map(d => d.a2Hist), borderColor: '#d62728', ...pt },
  { label: 'CQ hbc-b1 (phase 2)', data: DATA.map(d => d.b1Hist), borderColor: '#1f77b4', ...pt }
]);
mk('cohortShare', 'Sub-cohort fair-sharing score (Cohort weighted share)', 'score (per-mille of lendable CPU)',
  '(current borrowing + k × remembered borrowing) ÷ lendable CPU × 1000. The sub-cohort with the lower score is admitted first.', [
  { label: 'Cohort hbc-dept-a', data: DATA.map(d => d.aCohortShare), borderColor: '#d62728', ...pt },
  { label: 'Cohort hbc-dept-b', data: DATA.map(d => d.bCohortShare), borderColor: '#1f77b4', ...pt }
]);
mk('res', 'Admitted jobs per ClusterQueue (what each queue actually gets)', 'running jobs (0.2 CPU each)',
  '12 jobs fill the whole root Cohort (2.4 CPU). This is the outcome the other charts explain.', [
  { label: 'CQ hbc-a1', data: DATA.map(d => d.a1Reserving), borderColor: '#ff7f0e', ...pt },
  { label: 'CQ hbc-a2', data: DATA.map(d => d.a2Reserving), borderColor: '#d62728', ...pt },
  { label: 'CQ hbc-b1', data: DATA.map(d => d.b1Reserving), borderColor: '#1f77b4', ...pt }
]);
mk('cum', 'Total CPU consumed since the test started (cumulative usage)', 'CPU-seconds',
  'Running total of admitted jobs × 0.2 CPU × time, measured by the test (not reported by Kueue).', [
  { label: 'Cohort hbc-dept-a (total)', data: DATA.map(d => d.aCum), borderColor: '#d62728', ...pt },
  { label: 'CQ hbc-a2 (phase 2 sibling)', data: DATA.map(d => d.a2Cum), borderColor: '#ff7f0e', borderDash: [4, 4], ...pt },
  { label: 'Cohort hbc-dept-b (hbc-b1)', data: DATA.map(d => d.bCum), borderColor: '#1f77b4', ...pt }
]);
mkVs([
  ...vs('Cohort hbc-dept-a (a1+a2)', 'aCum', '#d62728'),
  ...vs('Cohort hbc-dept-b (b1)', 'bCum', '#1f77b4')
]);
</script>
</body>
</html>
`

const cohortRecencyTemplate = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Historical Borrowing: Cohort-level recency weighting</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
<style>
  body { font-family: system-ui, sans-serif; margin: 24px; color: #222; }
  .chart { max-width: 1000px; margin: 0 0 40px; }
  p { max-width: 1000px; }
</style>
</head>
<body>
<h1>Cohort-level Recency Weighting Across Multi-Queue Sub-Cohorts</h1>
<p>Sub-cohort <b>hbcr-dept-a</b> (queues a1 + a2) borrows alone in phase 1, then
stops. Sub-cohort <b>hbcr-dept-b</b> (queues b1 + b2) borrows alone in phase 2,
then stops. In phase 3 all four queues compete; <b>hbcr-dept-b</b> carries the
fresher cohort-level history, so <b>hbcr-dept-a</b> is prioritized first.</p>
<div class="chart" id="vsBox" hidden><canvas id="vs"></canvas></div>
<div class="chart"><canvas id="cohortHist"></canvas></div>
<div class="chart"><canvas id="cohortShare"></canvas></div>
<div class="chart"><canvas id="res"></canvas></div>
<div class="chart"><canvas id="cum"></canvas></div>
<script>
const DATA = __DATA__;
const PHASES = __PHASES__;
const labels = DATA.map(d => d.t.toFixed(0));
const pt = { pointRadius: 0, borderWidth: 2, tension: 0.2 };
const BASELINE = __BASELINE__;
const vs = (label, key, color) => !BASELINE ? [] : [
  { label: label + ' with historical borrowing', data: DATA.map(d => d[key]), borderColor: color, ...pt },
  { label: label + ' with plain DRS', data: BASELINE.map(d => d[key]), borderColor: color, borderDash: [6, 4], ...pt }
];
function mkVs(series) {
  if (!BASELINE) return;
  document.getElementById('vsBox').hidden = false;
  mk('vs', 'Total CPU consumed: historical borrowing (solid) vs plain DRS (dashed)', 'CPU-seconds',
    ['The same scenario run twice. The dashed run sets borrowingHistoryWeight: 0, so admission is ordered by current borrowing only.',
     'Where the lines of the same color diverge, historical borrowing changed who got the capacity.'], series);
}
const phaseLines = {
  id: 'phaseLines',
  afterDraw(chart) {
    const c = chart.ctx, a = chart.chartArea;
    PHASES.forEach((p, i) => {
      const idx = labels.findIndex(l => Number(l) >= p);
      if (idx < 0) return;
      const px = chart.scales.x.getPixelForValue(idx);
      c.save();
      c.strokeStyle = '#888';
      c.setLineDash([5, 5]);
      c.beginPath();
      c.moveTo(px, a.top);
      c.lineTo(px, a.bottom);
      c.stroke();
      c.fillStyle = '#666';
      if (i === 0) c.fillText('phase 1', a.left + 4, a.top + 12);
      c.fillText('phase ' + (i + 2), px + 4, a.top + 12);
      c.restore();
    });
  }
};
function mk(id, title, yLabel, note, series) {
  new Chart(document.getElementById(id), {
    type: 'line',
    data: { labels: labels, datasets: series },
    options: {
      responsive: true,
      interaction: { intersect: false, mode: 'index' },
      plugins: {
        title: { display: true, text: title, font: { size: 15 } },
        subtitle: { display: true, text: note, padding: { bottom: 8 } }
      },
      scales: {
        x: { title: { display: true, text: 'time since test start (seconds)' } },
        y: { title: { display: true, text: yLabel }, beginAtZero: true }
      }
    },
    plugins: [phaseLines]
  });
}
mk('cohortHist', 'Remembered borrowing per sub-cohort (Cohort historical borrowing)', 'CPU cores',
  'Decaying average of CPU the whole sub-cohort borrowed from the root Cohort. Higher = penalized against the peer sub-cohort.', [
  { label: 'Cohort hbcr-dept-a', data: DATA.map(d => d.aCohortHist), borderColor: '#d62728', ...pt },
  { label: 'Cohort hbcr-dept-b', data: DATA.map(d => d.bCohortHist), borderColor: '#1f77b4', ...pt }
]);
mk('cohortShare', 'Sub-cohort fair-sharing score (Cohort weighted share)', 'score (per-mille of lendable CPU)',
  '(current borrowing + k × remembered borrowing) ÷ lendable CPU × 1000. The sub-cohort with the lower score is admitted first.', [
  { label: 'Cohort hbcr-dept-a', data: DATA.map(d => d.aCohortShare), borderColor: '#d62728', ...pt },
  { label: 'Cohort hbcr-dept-b', data: DATA.map(d => d.bCohortShare), borderColor: '#1f77b4', ...pt }
]);
mk('res', 'Admitted jobs per sub-cohort (what each sub-cohort actually gets)', 'running jobs (0.2 CPU each)',
  'a1+a2 vs b1+b2. 12 jobs fill the whole root Cohort (2.4 CPU). This is the outcome the other charts explain.', [
  { label: 'Cohort hbcr-dept-a (a1+a2)', data: DATA.map(d => d.aReserving), borderColor: '#d62728', ...pt },
  { label: 'Cohort hbcr-dept-b (b1+b2)', data: DATA.map(d => d.bReserving), borderColor: '#1f77b4', ...pt }
]);
mk('cum', 'Total CPU consumed since the test started, per sub-cohort (cumulative usage)', 'CPU-seconds',
  'Running total of admitted jobs × 0.2 CPU × time, measured by the test (not reported by Kueue).', [
  { label: 'Cohort hbcr-dept-a', data: DATA.map(d => d.aCum), borderColor: '#d62728', ...pt },
  { label: 'Cohort hbcr-dept-b', data: DATA.map(d => d.bCum), borderColor: '#1f77b4', ...pt }
]);
mkVs([
  ...vs('Cohort hbcr-dept-a', 'aCum', '#d62728'),
  ...vs('Cohort hbcr-dept-b', 'bCum', '#1f77b4')
]);
</script>
</body>
</html>
`

func envDuration(name string, def time.Duration) time.Duration {
	if v := os.Getenv(name); v != "" {
		if secs, err := strconv.Atoi(v); err == nil && secs > 0 {
			return time.Duration(secs) * time.Second
		}
	}
	return def
}

// writeChart renders a chart template into ARTIFACTS as <name>.html and stores
// the raw samples next to it as <name>.json. When HBVIZ_BASELINE_DIR points at
// the artifacts of a run with borrowingHistoryWeight: 0 (plain DRS ordering),
// that run's <name>.json is embedded as BASELINE for side-by-side charts.
func writeChart(name, tpl string, samples any, replacements ...string) (string, error) {
	data, err := json.Marshal(samples)
	if err != nil {
		return "", err
	}
	dir := os.Getenv("ARTIFACTS")
	if dir == "" {
		dir = "."
	}
	if err := os.WriteFile(filepath.Join(dir, name+".json"), data, 0o644); err != nil {
		return "", err
	}
	baseline := []byte("null")
	if baseDir := os.Getenv("HBVIZ_BASELINE_DIR"); baseDir != "" {
		if baseline, err = os.ReadFile(filepath.Join(baseDir, name+".json")); err != nil {
			return "", err
		}
	}
	replacements = append(replacements, "__DATA__", string(data), "__BASELINE__", string(baseline))
	path := filepath.Join(dir, name+".html")
	return path, os.WriteFile(path, []byte(strings.NewReplacer(replacements...).Replace(tpl)), 0o644)
}

func secs(s float64) string { return strconv.FormatFloat(s, 'f', 0, 64) }

func writeHTML(samples []sample, warmupSeconds float64) (string, error) {
	// lendable is the cohort's total lendable cpu (cohort nominal + both CQs'
	// nominal). The weighted share is borrowing/lendable*1000, so dividing the
	// share back by 1000 and multiplying by lendable reconstructs the exact
	// effective borrowing (current + k * EMA) that fed the DRS score.
	lendable := cpuCores(cohortCPU) + 2*cpuCores(cqCPU)
	return writeChart("historical-borrowing-viz", htmlTemplate, samples,
		"__WARMUP__", secs(warmupSeconds),
		"__LENDABLE__", strconv.FormatFloat(lendable, 'f', 3, 64))
}

func writeFairnessHTML(samples []sample, phase1Seconds float64) (string, error) {
	return writeChart("historical-borrowing-fairness", fairnessTemplate, samples, "__PHASE1__", secs(phase1Seconds))
}

func writeRecencyHTML(samples []sample, p1Seconds, p2Seconds float64) (string, error) {
	return writeChart("historical-borrowing-recency", recencyTemplate, samples,
		"__PHASES__", fmt.Sprintf("[%s,%s]", secs(p1Seconds), secs(p2Seconds)))
}

const recencyTemplate = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Historical Borrowing: recency weighting</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
<style>
  body { font-family: system-ui, sans-serif; margin: 24px; color: #222; }
  .chart { max-width: 1000px; margin: 0 0 40px; }
  p { max-width: 1000px; }
</style>
</head>
<body>
<h1>Historical Borrowing is recency-weighted</h1>
<p><b>team-a</b> accrues alone in phase 1 (left of the first dashed line), then
stops. <b>team-b</b> accrues alone in phase 2 (between the dashed lines), then
stops. In phase 3 (right of the second line) both compete. By then team-a's
history has decayed for a whole phase while team-b's is fresh, so team-b carries
the larger remembered borrowing and team-a is favored for the contested capacity
at first.</p>
<p><b>Compare with plain fair sharing:</b> without historical borrowing, the score
only looks at current borrowing. At the start of phase 3 both teams borrow the same
amount, so plain fair sharing would split the 12 job slots 6/6 right away. In the
first chart, team-a instead takes most slots until team-b's remembered borrowing
decays, and then the split evens out.</p>
<div class="chart" id="vsBox" hidden><canvas id="vs"></canvas></div>
<div class="chart"><canvas id="res"></canvas></div>
<div class="chart"><canvas id="share"></canvas></div>
<div class="chart"><canvas id="hist"></canvas></div>
<div class="chart"><canvas id="cum"></canvas></div>
<script>
const DATA = __DATA__;
const PHASES = __PHASES__;
const labels = DATA.map(d => d.t.toFixed(0));
const pt = { pointRadius: 0, borderWidth: 2, tension: 0.2 };
const BASELINE = __BASELINE__;
const vs = (label, key, color) => !BASELINE ? [] : [
  { label: label + ' with historical borrowing', data: DATA.map(d => d[key]), borderColor: color, ...pt },
  { label: label + ' with plain DRS', data: BASELINE.map(d => d[key]), borderColor: color, borderDash: [6, 4], ...pt }
];
function mkVs(series) {
  if (!BASELINE) return;
  document.getElementById('vsBox').hidden = false;
  mk('vs', 'Total CPU consumed: historical borrowing (solid) vs plain DRS (dashed)', 'CPU-seconds',
    ['The same scenario run twice. The dashed run sets borrowingHistoryWeight: 0, so admission is ordered by current borrowing only.',
     'Where the lines of the same color diverge, historical borrowing changed who got the capacity.'], series);
}
const phaseLines = {
  id: 'phaseLines',
  afterDraw(chart) {
    const c = chart.ctx, a = chart.chartArea;
    PHASES.forEach((p, i) => {
      const idx = labels.findIndex(l => Number(l) >= p);
      if (idx < 0) return;
      const px = chart.scales.x.getPixelForValue(idx);
      c.save();
      c.strokeStyle = '#888';
      c.setLineDash([5, 5]);
      c.beginPath();
      c.moveTo(px, a.top);
      c.lineTo(px, a.bottom);
      c.stroke();
      c.fillStyle = '#666';
      if (i === 0) c.fillText('phase 1', a.left + 4, a.top + 12);
      c.fillText('phase ' + (i + 2), px + 4, a.top + 12);
      c.restore();
    });
  }
};
function mk(id, title, yLabel, note, series) {
  new Chart(document.getElementById(id), {
    type: 'line',
    data: { labels: labels, datasets: series },
    options: {
      responsive: true,
      interaction: { intersect: false, mode: 'index' },
      plugins: {
        title: { display: true, text: title, font: { size: 15 } },
        subtitle: { display: true, text: note, padding: { bottom: 8 } }
      },
      scales: {
        x: { title: { display: true, text: 'time since test start (seconds)' } },
        y: { title: { display: true, text: yLabel }, beginAtZero: true }
      }
    },
    plugins: [phaseLines]
  });
}
mk('hist', 'Remembered borrowing per ClusterQueue (historical borrowing)', 'CPU cores',
  'Decaying average of CPU each queue borrowed beyond its own quota; halves every borrowingHalfLifeTime once borrowing stops.', [
  { label: 'team-a', data: DATA.map(d => d.aHist), borderColor: '#d62728', ...pt },
  { label: 'team-b', data: DATA.map(d => d.bHist), borderColor: '#1f77b4', ...pt }
]);
mk('res', 'Admitted jobs per ClusterQueue (what each queue actually gets)', 'running jobs (0.2 CPU each)',
  '12 jobs fill the whole Cohort (2.4 CPU). This is the outcome the other charts explain.', [
  { label: 'team-a', data: DATA.map(d => d.aReserving), borderColor: '#d62728', ...pt },
  { label: 'team-b', data: DATA.map(d => d.bReserving), borderColor: '#1f77b4', ...pt }
]);
mk('share', 'Fair-sharing score that orders admission (ClusterQueue weighted share)', 'score (per-mille of lendable CPU)',
  '(current borrowing + k × remembered borrowing) ÷ lendable CPU × 1000. The queue with the lower score is admitted first.', [
  { label: 'team-a', data: DATA.map(d => d.aShare), borderColor: '#d62728', ...pt },
  { label: 'team-b', data: DATA.map(d => d.bShare), borderColor: '#1f77b4', ...pt }
]);
mk('cum', 'Total CPU consumed since the test started (cumulative usage)', 'CPU-seconds',
  'Running total of admitted jobs × 0.2 CPU × time, measured by the test (not reported by Kueue).', [
  { label: 'team-a', data: DATA.map(d => d.aCum), borderColor: '#d62728', ...pt },
  { label: 'team-b', data: DATA.map(d => d.bCum), borderColor: '#1f77b4', ...pt }
]);
mkVs([
  ...vs('team-a', 'aCum', '#d62728'),
  ...vs('team-b', 'bCum', '#1f77b4')
]);
</script>
</body>
</html>
`

const fairnessTemplate = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Historical Borrowing: long-term fairness</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
<style>
  body { font-family: system-ui, sans-serif; margin: 24px; color: #222; }
  .chart { max-width: 1000px; margin: 0 0 40px; }
  p { max-width: 1000px; }
</style>
</head>
<body>
<h1>Does current + k * EMA repay a cumulative head start?</h1>
<p><b>hb-a</b> borrows alone for the whole first phase (left of the dashed line),
many half-lives long, building a large cumulative head start. In the second phase
<b>hb-b</b> also demands continuously. Because the EMA forgets borrowing after a
few half-lives, hb-b gets a bounded make-up burst and then the two queues
split capacity evenly &mdash; so hb-a's head start is <b>never repaid</b>. The
cumulative-usage gap opens during phase 1 and then plateaus instead of closing.</p>
<div class="chart" id="vsBox" hidden><canvas id="vs"></canvas></div>
<div class="chart"><canvas id="cum"></canvas></div>
<div class="chart"><canvas id="gap"></canvas></div>
<div class="chart"><canvas id="res"></canvas></div>
<div class="chart"><canvas id="share"></canvas></div>
<script>
const DATA = __DATA__;
const PHASE1 = __PHASE1__;
const labels = DATA.map(d => d.t.toFixed(0));
const pt = { pointRadius: 0, borderWidth: 2, tension: 0.2 };
const BASELINE = __BASELINE__;
const vs = (label, key, color) => !BASELINE ? [] : [
  { label: label + ' with historical borrowing', data: DATA.map(d => d[key]), borderColor: color, ...pt },
  { label: label + ' with plain DRS', data: BASELINE.map(d => d[key]), borderColor: color, borderDash: [6, 4], ...pt }
];
function mkVs(series) {
  if (!BASELINE) return;
  document.getElementById('vsBox').hidden = false;
  mk('vs', 'Total CPU consumed: historical borrowing (solid) vs plain DRS (dashed)', 'CPU-seconds',
    ['The same scenario run twice. The dashed run sets borrowingHistoryWeight: 0, so admission is ordered by current borrowing only.',
     'Where the lines of the same color diverge, historical borrowing changed who got the capacity.'], series);
}
const phaseLine = {
  id: 'phaseLine',
  afterDraw(chart) {
    const idx = labels.findIndex(l => Number(l) >= PHASE1);
    if (idx < 0) return;
    const px = chart.scales.x.getPixelForValue(idx);
    const c = chart.ctx, a = chart.chartArea;
    c.save();
    c.strokeStyle = '#888';
    c.setLineDash([5, 5]);
    c.beginPath();
    c.moveTo(px, a.top);
    c.lineTo(px, a.bottom);
    c.stroke();
    c.fillStyle = '#666';
    c.fillText('phase 1', a.left + 4, a.top + 12);
    c.fillText('phase 2', px + 4, a.top + 12);
    c.restore();
  }
};
function mk(id, title, yLabel, note, series) {
  new Chart(document.getElementById(id), {
    type: 'line',
    data: { labels: labels, datasets: series },
    options: {
      responsive: true,
      interaction: { intersect: false, mode: 'index' },
      plugins: {
        title: { display: true, text: title, font: { size: 15 } },
        subtitle: { display: true, text: note, padding: { bottom: 8 } }
      },
      scales: {
        x: { title: { display: true, text: 'time since test start (seconds)' } },
        y: { title: { display: true, text: yLabel }, beginAtZero: true }
      }
    },
    plugins: [phaseLine]
  });
}
mk('cum', 'Total CPU consumed since the test started (cumulative usage)', 'CPU-seconds',
  'If history repaid the head start the two lines would meet; they stay apart.', [
  { label: 'hb-a', data: DATA.map(d => d.aCum), borderColor: '#d62728', ...pt },
  { label: 'hb-b', data: DATA.map(d => d.bCum), borderColor: '#1f77b4', ...pt }
]);
mk('gap', 'Head start of hb-a over hb-b (cumulative usage of hb-a minus hb-b)', 'CPU-seconds',
  'Grows while hb-a runs alone, then flattens instead of returning to 0: decayed history does not repay past borrowing.', [
  { label: 'gap', data: DATA.map(d => d.aCum - d.bCum), borderColor: '#9467bd', ...pt }
]);
mk('res', 'Admitted jobs per ClusterQueue (what each queue actually gets)', 'running jobs (0.2 CPU each)',
  '12 jobs fill the whole Cohort (2.4 CPU). This is the outcome the other charts explain.', [
  { label: 'hb-a', data: DATA.map(d => d.aReserving), borderColor: '#d62728', ...pt },
  { label: 'hb-b', data: DATA.map(d => d.bReserving), borderColor: '#1f77b4', ...pt }
]);
mk('share', 'Fair-sharing score that orders admission (ClusterQueue weighted share)', 'score (per-mille of lendable CPU)',
  '(current borrowing + k × remembered borrowing) ÷ lendable CPU × 1000. The queue with the lower score is admitted first.', [
  { label: 'hb-a', data: DATA.map(d => d.aShare), borderColor: '#d62728', ...pt },
  { label: 'hb-b', data: DATA.map(d => d.bShare), borderColor: '#1f77b4', ...pt }
]);
mkVs([
  ...vs('hb-a', 'aCum', '#d62728'),
  ...vs('hb-b', 'bCum', '#1f77b4')
]);
</script>
</body>
</html>
`

const htmlTemplate = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Historical Borrowing Fair Sharing</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
<style>
  body { font-family: system-ui, sans-serif; margin: 24px; color: #222; }
  .chart { max-width: 1000px; margin: 0 0 40px; }
  p { max-width: 1000px; }
</style>
</head>
<body>
<h1>Historical Borrowing Fair Sharing over time</h1>
<p><b>hb-a</b> borrows heavily on its own during the warm-up, building up historical
borrowing. After the dashed line <b>hb-b</b> joins with equal demand. Because hb-a's
remembered borrowing keeps its weighted share high, hb-b is prioritized for the free
capacity while hb-a's historical usage decays back down over time.</p>
<div class="chart" id="vsBox" hidden><canvas id="vs"></canvas></div>
<div class="chart"><canvas id="hist"></canvas></div>
<div class="chart"><canvas id="eff"></canvas></div>
<div class="chart"><canvas id="res"></canvas></div>
<div class="chart"><canvas id="share"></canvas></div>
<script>
const DATA = __DATA__;
const WARMUP = __WARMUP__;
const LENDABLE = __LENDABLE__;
const labels = DATA.map(d => d.t.toFixed(0));
const pt = { pointRadius: 0, borderWidth: 2, tension: 0.2 };
const BASELINE = __BASELINE__;
const vs = (label, key, color) => !BASELINE ? [] : [
  { label: label + ' with historical borrowing', data: DATA.map(d => d[key]), borderColor: color, ...pt },
  { label: label + ' with plain DRS', data: BASELINE.map(d => d[key]), borderColor: color, borderDash: [6, 4], ...pt }
];
function mkVs(series) {
  if (!BASELINE) return;
  document.getElementById('vsBox').hidden = false;
  mk('vs', 'Total CPU consumed: historical borrowing (solid) vs plain DRS (dashed)', 'CPU-seconds',
    ['The same scenario run twice. The dashed run sets borrowingHistoryWeight: 0, so admission is ordered by current borrowing only.',
     'Where the lines of the same color diverge, historical borrowing changed who got the capacity.'], series);
}
const warmupLine = {
  id: 'warmupLine',
  afterDraw(chart) {
    const idx = labels.findIndex(l => Number(l) >= WARMUP);
    if (idx < 0) return;
    const px = chart.scales.x.getPixelForValue(idx);
    const c = chart.ctx, a = chart.chartArea;
    c.save();
    c.strokeStyle = '#888';
    c.setLineDash([5, 5]);
    c.beginPath();
    c.moveTo(px, a.top);
    c.lineTo(px, a.bottom);
    c.stroke();
    c.fillStyle = '#666';
    c.fillText('warm-up: hb-a alone', a.left + 4, a.top + 12);
    c.fillText('hb-b joins', px + 4, a.top + 12);
    c.restore();
  }
};
function mk(id, title, yLabel, note, series) {
  new Chart(document.getElementById(id), {
    type: 'line',
    data: { labels: labels, datasets: series },
    options: {
      responsive: true,
      interaction: { intersect: false, mode: 'index' },
      plugins: {
        title: { display: true, text: title, font: { size: 15 } },
        subtitle: { display: true, text: note, padding: { bottom: 8 } }
      },
      scales: {
        x: { title: { display: true, text: 'time since test start (seconds)' } },
        y: { title: { display: true, text: yLabel }, beginAtZero: true }
      }
    },
    plugins: [warmupLine]
  });
}
mk('hist', 'Remembered borrowing per ClusterQueue (historical borrowing)', 'CPU cores',
  'Decaying average of CPU each queue borrowed beyond its own quota; halves every borrowingHalfLifeTime once borrowing stops.', [
  { label: 'hb-a', data: DATA.map(d => d.aHist), borderColor: '#d62728', ...pt },
  { label: 'hb-b', data: DATA.map(d => d.bHist), borderColor: '#1f77b4', ...pt }
]);
// Effective borrowing feeding the DRS score, reconstructed from the weighted
// share (share = effectiveBorrowing/lendable*1000, where effectiveBorrowing =
// currentBorrowing + k * EMA). Dashed overlay is the raw EMA for comparison.
mk('eff', 'Borrowing used for the score = current borrowing + k × remembered borrowing', 'CPU cores',
  'Solid: effective borrowing reconstructed from the weighted share. Dashed: remembered borrowing alone (k = 4 in the e2e config).', [
  { label: 'hb-a (DRS)', data: DATA.map(d => d.aShare / 1000 * LENDABLE), borderColor: '#d62728', ...pt },
  { label: 'hb-b (DRS)', data: DATA.map(d => d.bShare / 1000 * LENDABLE), borderColor: '#1f77b4', ...pt },
  { label: 'hb-a (EMA)', data: DATA.map(d => d.aHist), borderColor: '#d62728', borderDash: [4, 4], ...pt },
  { label: 'hb-b (EMA)', data: DATA.map(d => d.bHist), borderColor: '#1f77b4', borderDash: [4, 4], ...pt }
]);
mkVs([
  ...vs('hb-a', 'aCum', '#d62728'),
  ...vs('hb-b', 'bCum', '#1f77b4')
]);
mk('res', 'Admitted jobs per ClusterQueue (what each queue actually gets)', 'running jobs (0.2 CPU each)',
  '12 jobs fill the whole Cohort (2.4 CPU). This is the outcome the other charts explain.', [
  { label: 'hb-a', data: DATA.map(d => d.aReserving), borderColor: '#d62728', ...pt },
  { label: 'hb-b', data: DATA.map(d => d.bReserving), borderColor: '#1f77b4', ...pt }
]);
mk('share', 'Fair-sharing score that orders admission (ClusterQueue weighted share)', 'score (per-mille of lendable CPU)',
  '(current borrowing + k × remembered borrowing) ÷ lendable CPU × 1000. The queue with the lower score is admitted first.', [
  { label: 'hb-a', data: DATA.map(d => d.aShare), borderColor: '#d62728', ...pt },
  { label: 'hb-b', data: DATA.map(d => d.bShare), borderColor: '#1f77b4', ...pt }
]);
</script>
</body>
</html>
`
