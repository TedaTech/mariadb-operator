package conditions

import (
	"fmt"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func SetReplicaSQLThreadStopped(c Conditioner, msg string) {
	c.SetCondition(metav1.Condition{
		Type:    mariadbv1alpha1.ConditionTypeReplicaSQLThreadsRunning,
		Status:  metav1.ConditionFalse,
		Reason:  mariadbv1alpha1.ConditionReasonReplicaSQLThreadStopped,
		Message: fmt.Sprintf("Replica SQL thread stopped without error: %s", msg),
	})
}

func SetReplicaSQLThreadsRunning(c Conditioner) {
	c.SetCondition(metav1.Condition{
		Type:    mariadbv1alpha1.ConditionTypeReplicaSQLThreadsRunning,
		Status:  metav1.ConditionTrue,
		Reason:  mariadbv1alpha1.ConditionReasonReplicaSQLThreadsRunning,
		Message: "Replica SQL threads running",
	})
}
