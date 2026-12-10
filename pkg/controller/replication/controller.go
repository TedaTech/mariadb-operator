package replication

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/go-logr/logr"
	volumesnapshotv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	agentclient "github.com/mariadb-operator/mariadb-operator/v26/pkg/agent/client"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/builder"
	conditions "github.com/mariadb-operator/mariadb-operator/v26/pkg/condition"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/controller/configmap"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/controller/secret"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/controller/service"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/environment"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/metadata"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/refresolver"
	replicationresources "github.com/mariadb-operator/mariadb-operator/v26/pkg/replication"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/sql"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/statefulset"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

type Option func(*ReplicationReconciler)

func WithRefResolver(rr *refresolver.RefResolver) Option {
	return func(r *ReplicationReconciler) {
		r.refResolver = rr
	}
}

func WithSecretReconciler(sr *secret.SecretReconciler) Option {
	return func(rr *ReplicationReconciler) {
		rr.secretReconciler = sr
	}
}

func WithServiceReconciler(sr *service.ServiceReconciler) Option {
	return func(rr *ReplicationReconciler) {
		rr.serviceReconciler = sr
	}
}

type ReplicationReconciler struct {
	client.Client
	recorder            events.EventRecorder
	builder             *builder.Builder
	env                 *environment.OperatorEnv
	topologyManager     *TopologyManager
	refResolver         *refresolver.RefResolver
	secretReconciler    *secret.SecretReconciler
	configMapreconciler *configmap.ConfigMapReconciler
	serviceReconciler   *service.ServiceReconciler
}

func NewReplicationReconciler(client client.Client, recorder events.EventRecorder, builder *builder.Builder, env *environment.OperatorEnv,
	topologyManager *TopologyManager, opts ...Option) (*ReplicationReconciler, error) {
	r := &ReplicationReconciler{
		Client:          client,
		recorder:        recorder,
		builder:         builder,
		env:             env,
		topologyManager: topologyManager,
	}
	for _, setOpt := range opts {
		setOpt(r)
	}
	if r.refResolver == nil {
		r.refResolver = refresolver.New(client)
	}
	if r.secretReconciler == nil {
		reconciler, err := secret.NewSecretReconciler(client, builder)
		if err != nil {
			return nil, err
		}
		r.secretReconciler = reconciler
	}
	if r.configMapreconciler == nil {
		r.configMapreconciler = configmap.NewConfigMapReconciler(client, builder)
	}
	if r.serviceReconciler == nil {
		r.serviceReconciler = service.NewServiceReconciler(client)
	}
	return r, nil
}

type ReconcileRequest struct {
	mariadb                *mariadbv1alpha1.MariaDB
	key                    types.NamespacedName
	replClientSet          *ReplicationClientSet
	agentClientSet         *agentclient.ClientSet
	currentPrimaryReady    bool
	replicasSynced         bool
	currentPrimaryPodIndex *int // Inferred using MaxScale API, and fallback to MariaDB's status.currentPrimaryPodIndex
	// switchoverFromPodIndex is the primary a switchover in progress started from.
	switchoverFromPodIndex *int
}

// fromPrimaryPodIndex returns the primary a switchover started from, falling back to the
// status for callers reached outside a switchover.
func (r *ReconcileRequest) fromPrimaryPodIndex() (int, error) {
	if r.switchoverFromPodIndex != nil {
		return *r.switchoverFromPodIndex, nil
	}
	if r.mariadb.Status.CurrentPrimaryPodIndex == nil {
		return 0, errors.New("'status.currentPrimaryPodIndex' must be set")
	}
	return *r.mariadb.Status.CurrentPrimaryPodIndex, nil
}

func (r *ReconcileRequest) Close() error {
	if r.replClientSet != nil {
		r.replClientSet.close()
	}
	return nil
}

func (r *ReplicationReconciler) NewReconcileRequest(ctx context.Context, mdb *mariadbv1alpha1.MariaDB,
	currentPrimaryPodIndex *int) (*ReconcileRequest, error) {
	replClientSet, err := NewReplicationClientSet(mdb, r.refResolver)
	if err != nil {
		return nil, fmt.Errorf("error creating mariadb clientset: %v", err)
	}
	agentClientSet, err := agentclient.NewClientSet(ctx, mdb, r.env, r.refResolver)
	if err != nil {
		return nil, fmt.Errorf("error getting agent clientset: %v", err)
	}
	return &ReconcileRequest{
		mariadb:                mdb,
		key:                    client.ObjectKeyFromObject(mdb),
		replClientSet:          replClientSet,
		agentClientSet:         agentClientSet,
		currentPrimaryReady:    false,
		replicasSynced:         false,
		currentPrimaryPodIndex: currentPrimaryPodIndex,
	}, nil
}

func (r *ReplicationReconciler) Reconcile(ctx context.Context, mdb *mariadbv1alpha1.MariaDB) (ctrl.Result, error) {
	if !mdb.IsReplicationEnabled() {
		return ctrl.Result{}, nil
	}
	logger := log.FromContext(ctx).WithName("replication")
	switchoverLogger := log.FromContext(ctx).WithName("switchover")

	primaryPodIndex, err := r.currentPrimaryPodIndex(ctx, mdb, logger)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("error getting current primary Pod index: %w", err)
	}
	if primaryPodIndex == nil {
		// r.currentPrimaryPodIndex(...) falls back to MariaDB's status.currentPrimaryPodIndex.
		// If not set, it means that we are in early reconciliation stages, Pods still coming up.
		logger.V(1).Info("Primary Pod index not found. Requeuing...")
		return ctrl.Result{RequeueAfter: 1 * time.Second}, nil
	}

	req, err := r.NewReconcileRequest(ctx, mdb, primaryPodIndex)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("error creating reconcile request: %v", err)
	}
	defer req.Close()

	if mdb.IsReplicationSwitchoverRequired() {
		return ctrl.Result{}, r.reconcileSwitchover(ctx, req, switchoverLogger)
	}
	if result, err := r.reconcileReplication(ctx, req, logger); !result.IsZero() || err != nil {
		return result, err
	}
	return ctrl.Result{}, r.reconcileSwitchover(ctx, req, switchoverLogger)
}

func (r *ReplicationReconciler) reconcileReplication(ctx context.Context, req *ReconcileRequest, logger logr.Logger) (ctrl.Result, error) {
	if req.currentPrimaryPodIndex == nil {
		return ctrl.Result{}, errors.New("req.currentPrimaryPodIndex must be set")
	}
	semiSyncLogger := logger.WithName("semi-sync")

	if err := r.reconcileSemiSyncWhenReplicasAvailable(ctx, req, semiSyncLogger); err != nil {
		return ctrl.Result{}, fmt.Errorf("error reconciling semi-sync when clients available: %w", err)
	}

	if result, err := r.shouldReconcileReplication(ctx, req, logger); !result.IsZero() || err != nil {
		return result, err
	}
	// On the first bootstrap, the primary must be configured before the replicas are pointed at it, as 'ConfigurePrimary' creates
	// the replication user, and before it is armed in 'reconcileSemiSync'. A primary without role is skipped by
	// 'ReconcileReplicationInPod', and carrying on would leave the replicas unable to authenticate and the armed primary waiting
	// for an ACK that can not come, which is forever with a high semiSyncAckTimeout. Wait for the Status phase to assign its role.
	if shouldWaitForPrimaryRole(req.mariadb, *req.currentPrimaryPodIndex) {
		logger.V(1).Info("Primary Pod role not yet assigned and replication not configured yet. Requeuing...")
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}
	for _, i := range r.replicationPodIndexes(req, *req.currentPrimaryPodIndex) {
		if result, err := r.ReconcileReplicationInPod(
			ctx,
			req,
			i,
			logger,
			WithPrimaryPodIndex(*req.currentPrimaryPodIndex),
		); !result.IsZero() || err != nil {
			return result, err
		}
	}
	// After the Pods have been configured, so the primary is only armed once the replicas are able to acknowledge it. Exiting the
	// loop above early skips this, which is safe by construction: the same non-zero result short-circuits the MariaDB phase loop,
	// so the Maintenance phase does not hand write traffic back either. The node stays unarmed and read_only together.
	if err := r.reconcileSemiSync(ctx, req, *req.currentPrimaryPodIndex, semiSyncLogger); err != nil {
		return ctrl.Result{}, fmt.Errorf("error reconciling semi-sync: %w", err)
	}
	if !req.mariadb.HasConfiguredReplication() {
		if err := r.patchStatus(ctx, req.mariadb, func(status *mariadbv1alpha1.MariaDBStatus) {
			conditions.SetReplicationConfigured(status)
		}); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{}, nil
}

func (r *ReplicationReconciler) shouldReconcileReplication(ctx context.Context, req *ReconcileRequest,
	logger logr.Logger) (ctrl.Result, error) {
	if req.mariadb.IsSwitchingPrimary() {
		return ctrl.Result{}, nil
	}
	if req.mariadb.IsMaxScaleEnabled() {
		mxs, err := r.refResolver.MaxScale(ctx, req.mariadb.Spec.MaxScaleRef, req.mariadb.Namespace)
		if err != nil {
			// MaxScale is not present, so no conflict can occur. Safe to proceed with replication reconciliation.
			if apierrors.IsNotFound(err) {
				return ctrl.Result{}, nil
			}
			return ctrl.Result{}, fmt.Errorf("error getting MaxScale: %v", err)
		}
		if mxs.IsSwitchingPrimary() {
			logger.Info("MaxScale is switching primary. Requeuing..")
			return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}
	}
	if req.mariadb.IsMultiClusterSwitchoverPending() {
		// The MariaDB controller reconciles the GTIDs of a cluster being demoted to replica cluster in the multi-cluster phase,
		// which is only reached when this phase doesn't requeue. Configuring the primary replica before that results in
		// replication being unable to start, as the primary replica has no replication position to resume from.
		logger.V(1).Info("Ongoing cluster switchover detected. Skipping Galera multi-cluster reconciliation...")
		return ctrl.Result{}, nil
	}
	return ctrl.Result{}, nil
}

func (r *ReplicationReconciler) replicationPodIndexes(req *ReconcileRequest, primaryPodIndex int) []int {
	podIndexes := []int{
		primaryPodIndex,
	}
	for i := 0; i < int(req.mariadb.Spec.Replicas); i++ {
		if i != primaryPodIndex {
			podIndexes = append(podIndexes, i)
		}
	}
	return podIndexes
}

type ReconcilePodOpts struct {
	forceReplicaConfiguration bool
	volumeSnapshotKey         *types.NamespacedName
	primaryPodIndex           *int
}

type ReconcilePodOpt func(*ReconcilePodOpts)

func WithForceReplicaConfiguration(reconcile bool) ReconcilePodOpt {
	return func(rpo *ReconcilePodOpts) {
		rpo.forceReplicaConfiguration = reconcile
	}
}

func WithVolumeSnapshotKey(key *types.NamespacedName) ReconcilePodOpt {
	return func(rpo *ReconcilePodOpts) {
		rpo.volumeSnapshotKey = key
	}
}

// WithPrimaryPodIndex sets the index of the current primary Pod. It defaults to 'status.currentPrimaryPodIndex'.
func WithPrimaryPodIndex(index int) ReconcilePodOpt {
	return func(rpo *ReconcilePodOpts) {
		rpo.primaryPodIndex = &index
	}
}

func (r *ReplicationReconciler) ReconcileReplicationInPod(ctx context.Context, req *ReconcileRequest, podIndex int,
	logger logr.Logger, reconcilePodOpts ...ReconcilePodOpt) (ctrl.Result, error) {
	opts := ReconcilePodOpts{}
	for _, setOpt := range reconcilePodOpts {
		setOpt(&opts)
	}

	primaryPodIndexPtr := req.mariadb.Status.CurrentPrimaryPodIndex
	if opts.primaryPodIndex != nil {
		primaryPodIndexPtr = opts.primaryPodIndex
	}
	if primaryPodIndexPtr == nil {
		return ctrl.Result{}, errors.New("'status.currentPrimaryPodIndex' must be set")
	}
	primaryPodIndex := *primaryPodIndexPtr
	replStatus := ptr.Deref(req.mariadb.Status.Replication, mariadbv1alpha1.ReplicationStatus{})
	replRoles := replStatus.Roles
	pod := statefulset.PodName(req.mariadb.ObjectMeta, podIndex)
	topology := r.topologyManager.TopologyForMariaDB(req.mariadb, logger.WithValues("pod", pod))

	if primaryPodIndex == podIndex {
		if shouldSkipPrimaryReconciliation(req.mariadb, replRoles, pod, logger) {
			return ctrl.Result{}, nil
		}
		client, err := req.replClientSet.clientForIndex(ctx, primaryPodIndex)
		if err != nil {
			logger.V(1).Info("error getting current primary client", "err", err, "pod", pod)
			return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}

		if err := topology.ConfigurePrimary(ctx, client); err != nil {
			return ctrl.Result{}, fmt.Errorf("error configuring primary: %v", err)
		}
		return ctrl.Result{}, nil
	}

	if !opts.forceReplicaConfiguration {
		role, ok := replRoles[pod]
		if ok && role == mariadbv1alpha1.ReplicationRoleReplica {
			// "Replica" says nothing about WHICH primary this Pod follows. A
			// replica left pointing at a primary that no longer exists still
			// reports Slave_SQL_Running=Yes and stays classified Replica
			// forever, so this early return is the reason a survivor of a
			// failover has to be reattached by hand. Re-point it instead.
			stale, err := r.replicaFollowsWrongPrimary(ctx, req, podIndex, primaryPodIndex, pod, logger)
			if err != nil || !stale {
				return ctrl.Result{}, nil
			}
			logger.Info("Replica follows a stale primary, reconfiguring", "pod", pod)
		}
	}

	client, err := req.replClientSet.clientForIndex(ctx, podIndex)
	if err != nil {
		logger.V(1).Info("error getting replica client", "err", err, "pod", pod)
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	if !opts.forceReplicaConfiguration {
		needsRestore, err := ReplicaNeedsBackupRestore(ctx, req.mariadb, client)
		if err != nil {
			logger.V(1).Info("error checking whether replica needs a backup restore", "err", err, "pod", pod)
			return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}
		if needsRestore {
			logger.Info("Replica has an empty datadir, waiting for replica recovery to restore it from a PhysicalBackup", "pod", pod)
			return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}
	}

	replicaOpts, err := r.getReplicaOpts(ctx, req, pod, podIndex, client, logger, reconcilePodOpts...)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("error getting replica opts: %v", err)
	}
	if err := topology.ConfigureReplica(ctx, client, primaryPodIndex, replicaOpts...); err != nil {
		return ctrl.Result{}, fmt.Errorf("error configuring replica: %v", err)
	}
	return ctrl.Result{}, nil
}

// replicaMasterHost returns the host a replica is replicating from, empty when it is not
// replicating at all.
func (r *ReplicationReconciler) replicaMasterHost(ctx context.Context, req *ReconcileRequest,
	podIndex int, pod string, logger logr.Logger) (string, error) {
	client, err := req.replClientSet.clientForIndex(ctx, podIndex)
	if err != nil {
		logger.V(1).Info("error getting replica client to check its primary", "err", err, "pod", pod)
		return "", err
	}
	host, err := client.ReplicaMasterHost(ctx)
	if err != nil {
		logger.V(1).Info("error reading replica master host", "err", err, "pod", pod)
		return "", err
	}
	return host, nil
}

// primaryHost returns the host the operator would configure replicas to follow for a given
// primary index — the same expression ConfigureReplica uses.
func (r *ReplicationReconciler) primaryHost(req *ReconcileRequest, primaryPodIndex int) string {
	return statefulset.PodFQDNWithService(req.mariadb.ObjectMeta, primaryPodIndex, req.mariadb.InternalServiceKey().Name)
}

// replicaFollowsWrongPrimary reports whether an already-configured replica is
// replicating from something other than the current primary.
//
// Deliberately conservative: any error, and any empty Master_Host, reports
// false. Reconfiguring a replica resets its binlog and restarts replication, so
// the only acceptable false answer here is "leave it alone".
func (r *ReplicationReconciler) replicaFollowsWrongPrimary(ctx context.Context, req *ReconcileRequest,
	podIndex, primaryPodIndex int, pod string, logger logr.Logger) (bool, error) {
	host, err := r.replicaMasterHost(ctx, req, podIndex, pod, logger)
	if err != nil {
		return false, err
	}
	if host == "" {
		return false, nil
	}
	want := r.primaryHost(req, primaryPodIndex)
	if host == want {
		return false, nil
	}
	logger.V(1).Info("Replica follows an unexpected primary", "pod", pod, "master", host, "want", want)
	return true, nil
}

// replicaFollowsPrimary reports whether a replica is replicating from primaryPodIndex right
// now.
//
// The opposite bias to replicaFollowsWrongPrimary, because it gates a wait rather than a
// reconfiguration: anything that cannot be determined reports true, and the caller waits
// exactly as it would have. Only a replica positively observed to be following something
// else — or nothing at all, which no amount of waiting will change — reports false.
func (r *ReplicationReconciler) replicaFollowsPrimary(ctx context.Context, req *ReconcileRequest,
	podIndex, primaryPodIndex int, logger logr.Logger) bool {
	pod := statefulset.PodName(req.mariadb.ObjectMeta, podIndex)
	host, err := r.replicaMasterHost(ctx, req, podIndex, pod, logger)
	if err != nil {
		return true
	}
	return host == r.primaryHost(req, primaryPodIndex)
}

type replicaDatadir interface {
	GtidCurrentPos(ctx context.Context) (string, error)
	HasUserTables(ctx context.Context) (bool, error)
}

var errEmptyReplicaDatadir = errors.New("refusing to configure replication on an empty datadir: it has no GTID position and no user tables")

func ensureReplicaDatadirRestored(ctx context.Context, replica replicaDatadir) error {
	gtidCurrentPos, err := replica.GtidCurrentPos(ctx)
	if err != nil {
		return fmt.Errorf("error getting gtid_current_pos: %v", err)
	}
	if gtidCurrentPos != "" {
		return nil
	}
	hasUserTables, err := replica.HasUserTables(ctx)
	if err != nil {
		return fmt.Errorf("error checking user tables: %v", err)
	}
	if hasUserTables {
		return nil
	}
	return errEmptyReplicaDatadir
}

func (r *ReplicationReconciler) getReplicaOpts(ctx context.Context, req *ReconcileRequest, pod string, index int,
	replica replicaDatadir, logger logr.Logger, reconcilePodOpts ...ReconcilePodOpt) ([]ConfigureReplicaOpt, error) {
	opts := ReconcilePodOpts{}
	for _, setOpt := range reconcilePodOpts {
		setOpt(&opts)
	}

	if !opts.forceReplicaConfiguration {
		return nil, nil
	}
	if req.mariadb.HasConfiguredReplication() {
		if err := ensureReplicaDatadirRestored(ctx, replica); err != nil {
			return nil, err
		}
	}

	var gtid string
	if opts.volumeSnapshotKey != nil {
		var snapshot volumesnapshotv1.VolumeSnapshot
		if err := r.Get(ctx, *opts.volumeSnapshotKey, &snapshot); err != nil {
			return nil, fmt.Errorf("error getting %s VolumeSnapshot: %v", (*opts.volumeSnapshotKey).Name, err)
		}
		snapshotGtid, ok := snapshot.Annotations[metadata.GtidAnnotation]
		if !ok {
			return nil, fmt.Errorf("could not find GTID annotation %s in VolumeSnapshot", metadata.GtidAnnotation)
		}

		gtid = snapshotGtid
		logger.Info("Got replica GTID from VolumeSnapshot", "pod", pod, "gtid", gtid, "snapshot", snapshot.Name)
	} else {
		agentClient, err := req.agentClientSet.ClientForIndex(index)
		if err != nil {
			return nil, fmt.Errorf("error getting agent client: %v", err)
		}
		agentGtid, err := agentClient.Replication.GetGtid(ctx)
		if err != nil {
			return nil, fmt.Errorf("error requesting GTID to agent: %v", err)
		}

		gtid = agentGtid
		logger.Info("Got replica GTID from agent", "pod", pod, "gtid", gtid)
	}

	changeMasterGtid, err := mariadbv1alpha1.GtidSlavePos.MariaDBFormat()
	if err != nil {
		return nil, fmt.Errorf("error getting change master GTID: %v", err)
	}
	replicaOpts := []ConfigureReplicaOpt{
		WithGtidSlavePos(gtid),
		WithChangeMasterOpts(
			sql.WithChangeMasterGtid(changeMasterGtid),
		),
	}
	return replicaOpts, nil
}

func (r *ReplicationReconciler) patchStatus(ctx context.Context, mariadb *mariadbv1alpha1.MariaDB,
	patcher func(*mariadbv1alpha1.MariaDBStatus)) error {
	patch := client.MergeFrom(mariadb.DeepCopy())
	patcher(&mariadb.Status)
	return r.Status().Patch(ctx, mariadb, patch)
}

// shouldWaitForPrimaryRole indicates whether replication has never been configured and the primary Pod has no role assigned yet.
// Once replication has been configured, a primary without role does not stop the reconciliation.
func shouldWaitForPrimaryRole(mariadb *mariadbv1alpha1.MariaDB, primaryPodIndex int) bool {
	if mariadb.HasConfiguredReplication() {
		return false
	}
	replStatus := ptr.Deref(mariadb.Status.Replication, mariadbv1alpha1.ReplicationStatus{})
	_, ok := replStatus.Roles[statefulset.PodName(mariadb.ObjectMeta, primaryPodIndex)]
	return !ok
}

func shouldSkipPrimaryReconciliation(mariadb *mariadbv1alpha1.MariaDB, replRoles map[string]mariadbv1alpha1.ReplicationRole,
	pod string, logger logr.Logger) bool {
	role, ok := replRoles[pod]
	if !ok {
		logger.V(1).Info("Primary Pod role not yet assigned. Skipping reconciliation...", "pod", pod)
		return true
	}
	if mariadb.IsMultiClusterReplica() {
		return role == mariadbv1alpha1.ReplicationRolePrimaryReplica
	}
	if !mariadb.HasConfiguredReplication() {
		// The spec-primary pod reports role=Primary (via the currentPrimaryPodIndex
		// inference) as soon as status is defaulted, before ConfigurePrimary has
		// ever run. Skipping on role alone leaves a fresh cluster without a
		// configured primary - no replication user, read_only never asserted - so
		// replicas can never connect and never become ready. Configure the primary
		// at least once before trusting the role-based fast path.
		return false
	}
	return role == mariadbv1alpha1.ReplicationRolePrimary
}

func ReplicaNeedsBackupRestore(ctx context.Context, mariadb *mariadbv1alpha1.MariaDB, client *sql.Client) (bool, error) {
	if !RestoresEmptyReplicasFromBackup(mariadb) {
		return false, nil
	}
	isReplicaConfigured, err := client.IsReplicaConfigured(ctx)
	if err != nil {
		return false, err
	}
	gtidCurrentPos, err := client.GtidCurrentPos(ctx)
	if err != nil {
		return false, fmt.Errorf("error getting gtid_current_pos: %v", err)
	}
	return replicaNeedsBackupRestore(mariadb, isReplicaConfigured, gtidCurrentPos), nil
}

func replicaNeedsBackupRestore(mariadb *mariadbv1alpha1.MariaDB, isReplicaConfigured bool, gtidCurrentPos string) bool {
	return RestoresEmptyReplicasFromBackup(mariadb) && !isReplicaConfigured && gtidCurrentPos == ""
}

func InitReportsEmptyDatadir(pod *corev1.Pod) bool {
	for _, status := range pod.Status.InitContainerStatuses {
		if status.Name != builder.InitContainerName {
			continue
		}
		terminated := status.State.Terminated
		if status.State.Waiting != nil {
			terminated = status.LastTerminationState.Terminated
		}
		return terminated != nil && terminated.Message == replicationresources.EmptyDatadirTerminationMessage
	}
	return false
}

func RestoresEmptyReplicasFromBackup(mariadb *mariadbv1alpha1.MariaDB) bool {
	replication := ptr.Deref(mariadb.Spec.Replication, mariadbv1alpha1.Replication{})
	return replication.Replica.ReplicaBootstrapFrom != nil && mariadb.IsReplicaRecoveryEnabled() &&
		mariadb.HasConfiguredReplication() && !mariadb.IsMultiClusterReplica()
}
