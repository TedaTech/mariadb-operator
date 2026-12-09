package replication

import (
	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

func IgnoreReplicaPositionUpdates() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldMariaDB, ok := e.ObjectOld.(*mariadbv1alpha1.MariaDB)
			if !ok {
				return true
			}
			newMariaDB, ok := e.ObjectNew.(*mariadbv1alpha1.MariaDB)
			if !ok {
				return true
			}
			return !onlyReplicaPositionsChanged(oldMariaDB, newMariaDB)
		},
	}
}

func onlyReplicaPositionsChanged(oldMariaDB, newMariaDB *mariadbv1alpha1.MariaDB) bool {
	return equality.Semantic.DeepEqual(withoutReplicaPositions(oldMariaDB), withoutReplicaPositions(newMariaDB))
}

func withoutReplicaPositions(mariadb *mariadbv1alpha1.MariaDB) *mariadbv1alpha1.MariaDB {
	mdb := mariadb.DeepCopy()
	mdb.ResourceVersion = ""
	mdb.ManagedFields = nil
	if mdb.Status.Replication == nil {
		return mdb
	}
	for name, replica := range mdb.Status.Replication.Replicas {
		replica.GtidIOPos = nil
		replica.GtidCurrentPos = nil
		replica.SecondsBehindMaster = nil
		mdb.Status.Replication.Replicas[name] = replica
	}
	return mdb
}
