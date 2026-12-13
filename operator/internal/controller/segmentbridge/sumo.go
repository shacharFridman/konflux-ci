/*
Copyright 2026 Konflux CI.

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

package segmentbridge

import (
	"errors"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	konfluxv1alpha1 "github.com/konflux-ci/konflux-ci/operator/api/v1alpha1"
)

// bundledSegmentBridgeImage reads only the bundled hourly container image. The
// Sumo job has an independent pod spec so hourly customizations cannot grant it
// API credentials or change its runtime configuration.
func bundledSegmentBridgeImage(objects []client.Object) (string, error) {
	for _, obj := range objects {
		cj, ok := obj.(*batchv1.CronJob)
		if !ok || cj.Name != cronJobName {
			continue
		}
		for _, container := range cj.Spec.JobTemplate.Spec.Template.Spec.Containers {
			if container.Name == cronJobContainerName && container.Image != "" {
				return container.Image, nil
			}
		}
	}
	return "", errors.New("sumo is enabled but the bundled segment-bridge container image is missing")
}

func newSumoCronJob(image string, spec konfluxv1alpha1.KonfluxSegmentBridgeSpec) *batchv1.CronJob {
	secretEnv := func(name, secret string) corev1.EnvVar {
		return corev1.EnvVar{
			Name: name,
			ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: secret},
				Key:                  name,
			}},
		}
	}
	writeKey := secretEnv("SEGMENT_WRITE_KEY", segmentBridgeSecretName)
	if spec.SegmentKey == "" && spec.SegmentKeySecretRef != nil {
		writeKey.ValueFrom.SecretKeyRef = spec.SegmentKeySecretRef.DeepCopy()
	}

	return &batchv1.CronJob{
		TypeMeta: metav1.TypeMeta{APIVersion: batchv1.SchemeGroupVersion.String(), Kind: "CronJob"},
		ObjectMeta: metav1.ObjectMeta{
			Name: "segment-bridge-sumo", Namespace: segmentBridgeNamespace,
		},
		Spec: batchv1.CronJobSpec{
			Schedule: "0 */4 * * *", TimeZone: ptr.To("Etc/UTC"),
			ConcurrencyPolicy: batchv1.ForbidConcurrent,
			Suspend:           ptr.To(spec.Sumo.Suspend),
			JobTemplate: batchv1.JobTemplateSpec{Spec: batchv1.JobSpec{
				BackoffLimit: ptr.To(int32(0)),
				Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
					AutomountServiceAccountToken: ptr.To(false),
					RestartPolicy:                corev1.RestartPolicyNever,
					SecurityContext: &corev1.PodSecurityContext{
						RunAsNonRoot:   ptr.To(true),
						SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
					},
					Containers: []corev1.Container{{
						Name: "sumo", Image: image, Args: []string{"sumo"},
						Env: []corev1.EnvVar{
							secretEnv("SUMO_ACCESS_ID", "segment-bridge-sumo-config"),
							secretEnv("SUMO_ACCESS_KEY", "segment-bridge-sumo-config"),
							writeKey,
							secretEnv("SEGMENT_BATCH_API", segmentBridgeSecretName),
						},
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m"), corev1.ResourceMemory: resource.MustParse("64Mi")},
							Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("200m"), corev1.ResourceMemory: resource.MustParse("256Mi")},
						},
						SecurityContext: &corev1.SecurityContext{
							AllowPrivilegeEscalation: ptr.To(false),
							ReadOnlyRootFilesystem:   ptr.To(true),
							Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
						},
						VolumeMounts: []corev1.VolumeMount{{Name: "tmp", MountPath: "/tmp"}},
					}},
					Volumes: []corev1.Volume{{Name: "tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}},
				}},
			}},
		},
	}
}
