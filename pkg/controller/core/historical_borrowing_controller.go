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
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	schdcache "sigs.k8s.io/kueue/pkg/cache/scheduler"
	clientutil "sigs.k8s.io/kueue/pkg/util/client"
	"sigs.k8s.io/kueue/pkg/util/roletracker"
)

// historicalBorrowingReconciler samples and persists historical borrowing for a
// ClusterQueue or Cohort.
type historicalBorrowingReconciler[T client.Object] struct {
	name        string
	logName     string
	client      client.Client
	cache       *schdcache.Cache
	clock       clock.Clock
	elected     <-chan struct{}
	roleTracker *roletracker.RoleTracker

	newObj      func() T
	fairSharing func(T) **kueue.FairSharingStatus
	sync        func(c *schdcache.Cache, name string, status *kueue.HistoricalBorrowingStatus, now time.Time, leader bool) (*kueue.HistoricalBorrowingStatus, time.Duration, bool)
}

var (
	_ reconcile.Reconciler = (*historicalBorrowingReconciler[*kueue.ClusterQueue])(nil)
	_ reconcile.Reconciler = (*historicalBorrowingReconciler[*kueue.Cohort])(nil)
)

// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=clusterqueues,verbs=get;list;watch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=clusterqueues/status,verbs=get;patch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=cohorts,verbs=get;list;watch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=cohorts/status,verbs=get;patch

func (r *historicalBorrowingReconciler[T]) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	if !r.cache.HistoricalBorrowingActive() {
		return reconcile.Result{}, nil
	}
	obj := r.newObj()
	if err := r.client.Get(ctx, req.NamespacedName, obj); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}

	now := r.clock.Now().Truncate(time.Second)
	newStatus, requeueAfter, sampled := r.sync(r.cache, obj.GetName(), r.historicalStatus(obj), now, r.leader())
	if !sampled || (newStatus == nil && r.historicalStatus(obj) == nil) {
		return reconcile.Result{RequeueAfter: requeueAfter}, nil
	}
	err := clientutil.PatchStatus(ctx, r.client, obj, func() (bool, error) {
		fs := r.fairSharing(obj)
		if *fs == nil {
			*fs = &kueue.FairSharingStatus{}
		}
		(*fs).HistoricalBorrowingStatus = newStatus
		return true, nil
	}, clientutil.WithLoose())
	if err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	return reconcile.Result{RequeueAfter: requeueAfter}, nil
}

func historicalBorrowingStatus(fs *kueue.FairSharingStatus) *kueue.HistoricalBorrowingStatus {
	if fs == nil {
		return nil
	}
	return fs.HistoricalBorrowingStatus
}

func historicalBorrowingStatusUpdated(cache *schdcache.Cache, oldFS, newFS *kueue.FairSharingStatus) bool {
	if cache == nil || !cache.HistoricalBorrowingActive() {
		return false
	}
	return !equality.Semantic.DeepEqual(historicalBorrowingStatus(oldFS), historicalBorrowingStatus(newFS))
}

func (r *historicalBorrowingReconciler[T]) historicalStatus(obj T) *kueue.HistoricalBorrowingStatus {
	return historicalBorrowingStatus(*r.fairSharing(obj))
}

func (r *historicalBorrowingReconciler[T]) leader() bool {
	select {
	case <-r.elected:
		return true
	default:
		return false
	}
}

func (r *historicalBorrowingReconciler[T]) historicalStatusChanged(e event.UpdateEvent) bool {
	oldObj, oldOK := e.ObjectOld.(T)
	newObj, newOK := e.ObjectNew.(T)
	if !oldOK || !newOK || e.ObjectOld == nil || e.ObjectNew == nil {
		return false
	}
	return !equality.Semantic.DeepEqual(r.historicalStatus(oldObj), r.historicalStatus(newObj))
}

func (r *historicalBorrowingReconciler[T]) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(r.name).
		For(r.newObj(), builder.WithPredicates(predicate.Funcs{UpdateFunc: r.historicalStatusChanged})).
		WithOptions(controller.Options{
			NeedLeaderElection: new(false),
			LogConstructor:     roletracker.NewLogConstructor(r.roleTracker, r.logName),
		}).
		Complete(r)
}

func newHistoricalBorrowingCQReconciler(
	c client.Client,
	cache *schdcache.Cache,
	elected <-chan struct{},
	rt *roletracker.RoleTracker,
) *historicalBorrowingReconciler[*kueue.ClusterQueue] {
	return &historicalBorrowingReconciler[*kueue.ClusterQueue]{
		name:        "historical_borrowing_clusterqueue_controller",
		logName:     "historical-borrowing-clusterqueue-reconciler",
		client:      c,
		cache:       cache,
		clock:       realClock,
		elected:     elected,
		roleTracker: rt,
		newObj:      func() *kueue.ClusterQueue { return &kueue.ClusterQueue{} },
		fairSharing: func(cq *kueue.ClusterQueue) **kueue.FairSharingStatus { return &cq.Status.FairSharing },
		sync: func(cc *schdcache.Cache, name string, status *kueue.HistoricalBorrowingStatus, now time.Time, leader bool) (*kueue.HistoricalBorrowingStatus, time.Duration, bool) {
			return cc.SyncClusterQueueHistoricalBorrowing(kueue.ClusterQueueReference(name), status, now, leader)
		},
	}
}

func newHistoricalBorrowingCohortReconciler(
	c client.Client,
	cache *schdcache.Cache,
	elected <-chan struct{},
	rt *roletracker.RoleTracker,
) *historicalBorrowingReconciler[*kueue.Cohort] {
	return &historicalBorrowingReconciler[*kueue.Cohort]{
		name:        "historical_borrowing_cohort_controller",
		logName:     "historical-borrowing-cohort-reconciler",
		client:      c,
		cache:       cache,
		clock:       realClock,
		elected:     elected,
		roleTracker: rt,
		newObj:      func() *kueue.Cohort { return &kueue.Cohort{} },
		fairSharing: func(cohort *kueue.Cohort) **kueue.FairSharingStatus { return &cohort.Status.FairSharing },
		sync: func(cc *schdcache.Cache, name string, status *kueue.HistoricalBorrowingStatus, now time.Time, leader bool) (*kueue.HistoricalBorrowingStatus, time.Duration, bool) {
			return cc.SyncCohortHistoricalBorrowing(kueue.CohortReference(name), status, now, leader)
		},
	}
}

func setupHistoricalBorrowingControllers(mgr ctrl.Manager, cc *schdcache.Cache, rt *roletracker.RoleTracker) (string, error) {
	if !cc.HistoricalBorrowingActive() {
		return "", nil
	}
	if err := newHistoricalBorrowingCQReconciler(mgr.GetClient(), cc, mgr.Elected(), rt).SetupWithManager(mgr); err != nil {
		return "HistoricalBorrowingClusterQueue", err
	}
	if err := newHistoricalBorrowingCohortReconciler(mgr.GetClient(), cc, mgr.Elected(), rt).SetupWithManager(mgr); err != nil {
		return "HistoricalBorrowingCohort", err
	}
	return "", nil
}
