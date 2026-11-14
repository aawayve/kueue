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
	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/constants"
	"sigs.k8s.io/kueue/pkg/util/roletracker"
)

var (
	// +metricsdoc:group=optional_clusterqueue_resources
	// +metricsdoc:labels=cluster_queue="the name of the ClusterQueue",resource="the resource name",replica_role="one of `leader`, `follower`, or `standalone`"
	ClusterQueueHistoricalBorrowing *prometheus.GaugeVec

	// +metricsdoc:group=cohort
	// +metricsdoc:labels=cohort="the name of the Cohort",resource="the resource name",replica_role="one of `leader`, `follower`, or `standalone`"
	CohortHistoricalBorrowing *prometheus.GaugeVec
)

func initHistoricalBorrowingMetricVectors(clusterQueueMetricsLabels, cohortMetricLabels []string) {
	ClusterQueueHistoricalBorrowing = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Subsystem: constants.KueueName,
			Name:      "cluster_queue_historical_borrowing",
			Help:      "Reports the ClusterQueue's half-life decayed borrowing average per resource, in the same units as the resource's quota.",
		}, append([]string{"cluster_queue", "resource", "replica_role"}, clusterQueueMetricsLabels...),
	)
	trackGaugeVec(ClusterQueueHistoricalBorrowing, gaugeCleanupScopeClusterQueueResource)

	CohortHistoricalBorrowing = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Subsystem: constants.KueueName,
			Name:      "cohort_historical_borrowing",
			Help:      "Reports the Cohort's half-life decayed borrowing average per resource, in the same units as the resource's quota.",
		}, append([]string{"cohort", "resource", "replica_role"}, cohortMetricLabels...),
	)
	trackGaugeVec(CohortHistoricalBorrowing, gaugeCleanupScopeCohort)
}

func registerHistoricalBorrowingMetrics() {
	metrics.Registry.MustRegister(
		ClusterQueueHistoricalBorrowing,
		CohortHistoricalBorrowing,
	)
}

func ReportClusterQueueHistoricalBorrowing(cq kueue.ClusterQueueReference, resource corev1.ResourceName, borrowed float64, customLabelValues []string, tracker *roletracker.RoleTracker) {
	labels := append([]string{string(cq), string(resource), roletracker.GetRole(tracker)}, customLabelValues...)
	ClusterQueueHistoricalBorrowing.WithLabelValues(labels...).Set(borrowed)
}

func ClearClusterQueueHistoricalBorrowing(cq kueue.ClusterQueueReference) {
	ClusterQueueHistoricalBorrowing.DeletePartialMatch(prometheus.Labels{"cluster_queue": string(cq)})
}

func ReportCohortHistoricalBorrowing(cohort kueue.CohortReference, resource corev1.ResourceName, borrowed float64, customLabelValues []string, tracker *roletracker.RoleTracker) {
	labels := append([]string{string(cohort), string(resource), roletracker.GetRole(tracker)}, customLabelValues...)
	CohortHistoricalBorrowing.WithLabelValues(labels...).Set(borrowed)
}

func ClearCohortHistoricalBorrowing(cohort kueue.CohortReference) {
	CohortHistoricalBorrowing.DeletePartialMatch(prometheus.Labels{"cohort": string(cohort)})
}
