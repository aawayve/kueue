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

package v1beta2

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestSetDefaults_HistoricalBorrowing(t *testing.T) {
	cases := map[string]struct {
		hb   *HistoricalBorrowingConfig
		want *HistoricalBorrowingConfig
	}{
		"defaults sampling interval and history weight": {
			hb: &HistoricalBorrowingConfig{},
			want: &HistoricalBorrowingConfig{
				BorrowingSamplingInterval: metav1.Duration{Duration: 5 * time.Minute},
				BorrowingHistoryWeight:    new(resource.MustParse("1")),
			},
		},
		"preserves explicit sampling interval and history weight": {
			hb: &HistoricalBorrowingConfig{
				BorrowingSamplingInterval: metav1.Duration{Duration: time.Minute},
				BorrowingHistoryWeight:    new(resource.MustParse("2")),
			},
			want: &HistoricalBorrowingConfig{
				BorrowingSamplingInterval: metav1.Duration{Duration: time.Minute},
				BorrowingHistoryWeight:    new(resource.MustParse("2")),
			},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := &Configuration{
				FairSharing: &FairSharing{HistoricalBorrowing: tc.hb},
			}
			SetDefaults_Configuration(cfg)
			if diff := cmp.Diff(tc.want, cfg.FairSharing.HistoricalBorrowing); diff != "" {
				t.Errorf("SetDefaults_Configuration() mismatch (-want,+got):\n%s", diff)
			}
		})
	}
}
