package controller

import (
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/builder"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
)

// holdBackStandaloneAgentImage keeps the running agent image of a standalone while the agent image is the only change to
// its Pod template, so that a new agent image rides along with the next restart instead of restarting the only Pod.
func holdBackStandaloneAgentImage(desired, existing *appsv1.StatefulSet) *appsv1.StatefulSet {
	runningImage, ok := agentImage(&existing.Spec.Template.Spec)
	if !ok {
		return desired
	}
	desiredImage, ok := agentImage(&desired.Spec.Template.Spec)
	if !ok || desiredImage == runningImage {
		return desired
	}
	heldBack := desired.DeepCopy()
	for i := range heldBack.Spec.Template.Spec.Containers {
		if heldBack.Spec.Template.Spec.Containers[i].Name == builder.AgentContainerName {
			heldBack.Spec.Template.Spec.Containers[i].Image = runningImage
		}
	}
	if !equality.Semantic.DeepDerivative(heldBack.Spec.Template, existing.Spec.Template) {
		return desired
	}
	return heldBack
}

func agentImage(podSpec *corev1.PodSpec) (string, bool) {
	for _, container := range podSpec.Containers {
		if container.Name == builder.AgentContainerName {
			return container.Image, true
		}
	}
	return "", false
}
