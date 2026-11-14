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

package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	configapi "sigs.k8s.io/kueue/apis/config/v1beta2"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/util/roletracker"
	testingmetrics "sigs.k8s.io/kueue/pkg/util/testing/metrics"
)

func TestHistoricalBorrowingMetricsRegistrationAndLint(t *testing.T) {
	InitMetricVectors(nil)
	registry := prometheus.NewRegistry()
	originalRegistry := ctrlmetrics.Registry
	ctrlmetrics.Registry = registry
	t.Cleanup(func() {
		ctrlmetrics.Registry = originalRegistry
		InitMetricVectors(nil)
	})

	Register()
	ReportClusterQueueHistoricalBorrowing("cq-hb", corev1.ResourceCPU, 2.5, nil, nil)
	ReportCohortHistoricalBorrowing("cohort-hb", corev1.ResourceCPU, 1.25, nil, nil)

	for _, name := range []string{
		"kueue_cluster_queue_historical_borrowing",
		"kueue_cohort_historical_borrowing",
	} {
		count, err := testutil.GatherAndCount(registry, name)
		if err != nil {
			t.Fatalf("GatherAndCount(%s): %v", name, err)
		}
		if count != 1 {
			t.Errorf("GatherAndCount(%s) = %d, want 1", name, count)
		}
	}

	problems, err := testutil.GatherAndLint(registry,
		"kueue_cluster_queue_historical_borrowing",
		"kueue_cohort_historical_borrowing",
	)
	if err != nil {
		t.Fatalf("GatherAndLint: %v", err)
	}
	if len(problems) != 0 {
		t.Errorf("unexpected promlint problems: %v", problems)
	}
}

func TestHistoricalBorrowingMetricsCleanupAndCustomLabels(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.CustomMetricLabels, true)
	cl := NewCustomLabels([]configapi.ControllerMetricsCustomLabel{
		{Name: "cq_team", SourceKind: new(configapi.SourceKindClusterQueue)},
		{Name: "ch_team", SourceKind: new(configapi.SourceKindCohort)},
	})
	t.Cleanup(func() { InitMetricVectors(nil) })

	cl.CQStore("cq-a", map[string]string{"cq_team": "ml"}, nil)
	cl.CohortStore("ch-a", map[string]string{"ch_team": "research"}, nil)

	leader := roletracker.NewFakeRoleTracker(roletracker.RoleLeader)
	follower := roletracker.NewFakeRoleTracker(roletracker.RoleFollower)

	ReportClusterQueueHistoricalBorrowing("cq-a", corev1.ResourceCPU, 3.5, cl.CQGet("cq-a"), leader)
	ReportClusterQueueHistoricalBorrowing("cq-a", corev1.ResourceCPU, 3.5, cl.CQGet("cq-a"), follower)
	ReportCohortHistoricalBorrowing("ch-a", corev1.ResourceCPU, 1.5, cl.CohortGet("ch-a"), leader)
	ReportCohortHistoricalBorrowing("ch-a", corev1.ResourceCPU, 1.5, cl.CohortGet("ch-a"), follower)

	dps := testingmetrics.CollectFilteredGaugeVec(ClusterQueueHistoricalBorrowing, map[string]string{
		"cluster_queue":  "cq-a",
		"resource":       "cpu",
		"replica_role":   roletracker.RoleLeader,
		"custom_cq_team": "ml",
	})
	if len(dps) != 1 || dps[0].Value != 3.5 {
		t.Fatalf("unexpected CQ historical borrowing data points: %+v", dps)
	}

	chDps := testingmetrics.CollectFilteredGaugeVec(CohortHistoricalBorrowing, map[string]string{
		"cohort":         "ch-a",
		"resource":       "cpu",
		"replica_role":   roletracker.RoleLeader,
		"custom_ch_team": "research",
	})
	if len(chDps) != 1 || chDps[0].Value != 1.5 {
		t.Fatalf("unexpected Cohort historical borrowing data points: %+v", chDps)
	}

	ClearGaugeMetricsForRole(roletracker.RoleFollower)
	expectFilteredMetricsCount(t, ClusterQueueHistoricalBorrowing, 0, "cluster_queue", "cq-a", "replica_role", roletracker.RoleFollower)
	expectFilteredMetricsCount(t, CohortHistoricalBorrowing, 0, "cohort", "ch-a", "replica_role", roletracker.RoleFollower)
	expectFilteredMetricsCount(t, ClusterQueueHistoricalBorrowing, 1, "cluster_queue", "cq-a", "replica_role", roletracker.RoleLeader)
	expectFilteredMetricsCount(t, CohortHistoricalBorrowing, 1, "cohort", "ch-a", "replica_role", roletracker.RoleLeader)

	ClearClusterQueueResourceMetrics("cq-a")
	expectFilteredMetricsCount(t, ClusterQueueHistoricalBorrowing, 0, "cluster_queue", "cq-a")

	ClearCohortMetrics("ch-a")
	expectFilteredMetricsCount(t, CohortHistoricalBorrowing, 0, "cohort", "ch-a")
}
