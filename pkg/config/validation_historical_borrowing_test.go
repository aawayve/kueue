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

package config

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"

	configapi "sigs.k8s.io/kueue/apis/config/v1beta2"
	"sigs.k8s.io/kueue/pkg/features"
)

func TestValidateFairSharingStrategy(t *testing.T) {
	validHB := func() *configapi.HistoricalBorrowingConfig {
		return &configapi.HistoricalBorrowingConfig{
			BorrowingHalfLifeTime:     metav1.Duration{Duration: time.Hour},
			BorrowingSamplingInterval: metav1.Duration{Duration: time.Minute},
		}
	}
	cases := map[string]struct {
		gateEnabled bool
		fs          *configapi.FairSharing
		wantErr     field.ErrorList
	}{
		"valid historical borrowing": {
			gateEnabled: true,
			fs:          &configapi.FairSharing{Strategy: configapi.DRSStrategyHistoricalBorrowing, HistoricalBorrowing: validHB()},
		},
		"valid boundary values (1s interval, weight 0 and 10)": {
			gateEnabled: true,
			fs: &configapi.FairSharing{
				Strategy: configapi.DRSStrategyHistoricalBorrowing,
				HistoricalBorrowing: &configapi.HistoricalBorrowingConfig{
					BorrowingHalfLifeTime:     metav1.Duration{Duration: time.Hour},
					BorrowingSamplingInterval: metav1.Duration{Duration: time.Second},
					BorrowingHistoryWeight:    new(resource.MustParse("10")),
				},
			},
		},
		"forbidden when feature gate is disabled": {
			gateEnabled: false,
			fs:          &configapi.FairSharing{Strategy: configapi.DRSStrategyHistoricalBorrowing, HistoricalBorrowing: validHB()},
			wantErr:     field.ErrorList{&field.Error{Type: field.ErrorTypeForbidden, Field: "fairSharing.strategy"}},
		},
		"requires historicalBorrowing config": {
			gateEnabled: true,
			fs:          &configapi.FairSharing{Strategy: configapi.DRSStrategyHistoricalBorrowing},
			wantErr:     field.ErrorList{&field.Error{Type: field.ErrorTypeRequired, Field: "fairSharing.historicalBorrowing"}},
		},
		"forbidden with Borrowing strategy": {
			gateEnabled: true,
			fs:          &configapi.FairSharing{Strategy: configapi.DRSStrategyBorrowing, HistoricalBorrowing: validHB()},
			wantErr:     field.ErrorList{&field.Error{Type: field.ErrorTypeForbidden, Field: "fairSharing.historicalBorrowing"}},
		},
		"unsupported strategy": {
			gateEnabled: true,
			fs:          &configapi.FairSharing{Strategy: configapi.DRSStrategy("Bogus")},
			wantErr:     field.ErrorList{&field.Error{Type: field.ErrorTypeNotSupported, Field: "fairSharing.strategy"}},
		},
		"missing half-life and zero sampling interval": {
			gateEnabled: true,
			fs:          &configapi.FairSharing{Strategy: configapi.DRSStrategyHistoricalBorrowing, HistoricalBorrowing: &configapi.HistoricalBorrowingConfig{}},
			wantErr: field.ErrorList{
				&field.Error{Type: field.ErrorTypeRequired, Field: "fairSharing.historicalBorrowing.borrowingHalfLifeTime"},
				&field.Error{Type: field.ErrorTypeInvalid, Field: "fairSharing.historicalBorrowing.borrowingSamplingInterval"},
			},
		},
		"negative half-life and sub-second sampling interval": {
			gateEnabled: true,
			fs: &configapi.FairSharing{
				Strategy: configapi.DRSStrategyHistoricalBorrowing,
				HistoricalBorrowing: &configapi.HistoricalBorrowingConfig{
					BorrowingHalfLifeTime:     metav1.Duration{Duration: -time.Hour},
					BorrowingSamplingInterval: metav1.Duration{Duration: 500 * time.Millisecond},
				},
			},
			wantErr: field.ErrorList{
				&field.Error{Type: field.ErrorTypeInvalid, Field: "fairSharing.historicalBorrowing.borrowingHalfLifeTime"},
				&field.Error{Type: field.ErrorTypeInvalid, Field: "fairSharing.historicalBorrowing.borrowingSamplingInterval"},
			},
		},
		"negative borrowingHistoryWeight": {
			gateEnabled: true,
			fs: &configapi.FairSharing{
				Strategy: configapi.DRSStrategyHistoricalBorrowing,
				HistoricalBorrowing: &configapi.HistoricalBorrowingConfig{
					BorrowingHalfLifeTime:     metav1.Duration{Duration: time.Hour},
					BorrowingSamplingInterval: metav1.Duration{Duration: time.Minute},
					BorrowingHistoryWeight:    new(resource.MustParse("-1")),
				},
			},
			wantErr: field.ErrorList{&field.Error{Type: field.ErrorTypeInvalid, Field: "fairSharing.historicalBorrowing.borrowingHistoryWeight"}},
		},
		"borrowingHistoryWeight over 10": {
			gateEnabled: true,
			fs: &configapi.FairSharing{
				Strategy: configapi.DRSStrategyHistoricalBorrowing,
				HistoricalBorrowing: &configapi.HistoricalBorrowingConfig{
					BorrowingHalfLifeTime:     metav1.Duration{Duration: time.Hour},
					BorrowingSamplingInterval: metav1.Duration{Duration: time.Minute},
					BorrowingHistoryWeight:    new(resource.MustParse("10.1")),
				},
			},
			wantErr: field.ErrorList{&field.Error{Type: field.ErrorTypeInvalid, Field: "fairSharing.historicalBorrowing.borrowingHistoryWeight"}},
		},
	}

	ignoreErrDetails := cmpopts.IgnoreFields(field.Error{}, "Detail", "BadValue")
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			features.SetFeatureGateDuringTest(t, features.HistoricalBorrowingFairSharing, tc.gateEnabled)
			got := validateFairSharingStrategy(tc.fs)
			if diff := cmp.Diff(tc.wantErr, got, ignoreErrDetails); diff != "" {
				t.Errorf("validateFairSharingStrategy() mismatch (-want,+got):\n%s", diff)
			}
		})
	}
}
