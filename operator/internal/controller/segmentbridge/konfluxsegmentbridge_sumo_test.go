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
	"context"
	"encoding/json"
	"testing"

	"github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	konfluxv1alpha1 "github.com/konflux-ci/konflux-ci/operator/api/v1alpha1"
	"github.com/konflux-ci/konflux-ci/operator/internal/constant"
	"github.com/konflux-ci/konflux-ci/operator/pkg/manifests"
	"github.com/konflux-ci/konflux-ci/operator/pkg/tracking"
)

func sumoSpec(t *testing.T, raw string) konfluxv1alpha1.KonfluxSegmentBridgeSpec {
	t.Helper()
	var spec konfluxv1alpha1.KonfluxSegmentBridgeSpec
	if err := json.Unmarshal([]byte(raw), &spec); err != nil {
		t.Fatal(err)
	}
	return spec
}

func sumoTestReconciler(t *testing.T) (*KonfluxSegmentBridgeReconciler, *konfluxv1alpha1.KonfluxSegmentBridge) {
	t.Helper()
	g := gomega.NewWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(corev1.AddToScheme(scheme)).To(gomega.Succeed())
	g.Expect(batchv1.AddToScheme(scheme)).To(gomega.Succeed())
	g.Expect(konfluxv1alpha1.AddToScheme(scheme)).To(gomega.Succeed())
	owner := &konfluxv1alpha1.KonfluxSegmentBridge{ObjectMeta: metav1.ObjectMeta{Name: CRName, UID: types.UID("sumo-owner")}}
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(owner).Build()
	return &KonfluxSegmentBridgeReconciler{Client: cl, Scheme: scheme}, owner
}

func applySumoTestManifests(t *testing.T, r *KonfluxSegmentBridgeReconciler, owner *konfluxv1alpha1.KonfluxSegmentBridge, spec konfluxv1alpha1.KonfluxSegmentBridgeSpec) {
	t.Helper()
	g := gomega.NewWithT(t)
	tc := tracking.NewClientWithOwnership(r.Client, tracking.OwnershipConfig{
		Owner: owner, OwnerLabelKey: constant.KonfluxOwnerLabel,
		ComponentLabelKey: constant.KonfluxComponentLabel, Component: string(manifests.SegmentBridge), FieldManager: FieldManager,
	})
	g.Expect(r.applyManifests(context.Background(), tc, spec)).To(gomega.Succeed())
	g.Expect(tc.CleanupOrphans(context.Background(), constant.KonfluxOwnerLabel, owner.Name, SegmentBridgeCleanupGVKs,
		tracking.WithClusterScopedAllowList(SegmentBridgeClusterScopedAllowList))).To(gomega.Succeed())
}

func TestSumoDisabledByDefault(t *testing.T) {
	for _, raw := range []string{`{}`, `{"sumo":{}}`, `{"sumo":{"enabled":false,"suspend":true}}`} {
		t.Run(raw, func(t *testing.T) {
			g := gomega.NewWithT(t)
			r, owner := sumoTestReconciler(t)
			r.ObjectStore = &fakeManifestSource{objects: []client.Object{getSegmentBridgeCronJob(t)}}
			applySumoTestManifests(t, r, owner, sumoSpec(t, raw))
			jobs := &batchv1.CronJobList{}
			g.Expect(r.List(context.Background(), jobs)).To(gomega.Succeed())
			g.Expect(jobs.Items).To(gomega.HaveLen(1))
			g.Expect(jobs.Items[0].Name).To(gomega.Equal("segment-bridge"))
		})
	}
}

func TestSumoRuntimeAndIsolation(t *testing.T) {
	g := gomega.NewWithT(t)
	r, owner := sumoTestReconciler(t)
	hourly := getSegmentBridgeCronJob(t)
	image := hourly.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Image
	r.ObjectStore = &fakeManifestSource{objects: []client.Object{hourly}}
	spec := sumoSpec(t, `{"sumo":{"enabled":true},"cronJob":{"env":[{"name":"HTTP_PROXY","value":"http://hourly-only"}],"resources":{"requests":{"cpu":"900m"}}}}`)
	applySumoTestManifests(t, r, owner, spec)
	cj := &batchv1.CronJob{}
	g.Expect(r.Get(context.Background(), client.ObjectKey{Namespace: "segment-bridge", Name: "segment-bridge-sumo"}, cj)).To(gomega.Succeed())
	g.Expect(metav1.IsControlledBy(cj, owner)).To(gomega.BeTrue())
	g.Expect(cj.Spec.Schedule).To(gomega.Equal("0 */4 * * *"))
	g.Expect(cj.Spec.TimeZone).To(gomega.Equal(ptr.To("Etc/UTC")))
	g.Expect(cj.Spec.Suspend).To(gomega.Equal(ptr.To(false)))
	g.Expect(cj.Spec.ConcurrencyPolicy).To(gomega.Equal(batchv1.ForbidConcurrent))
	g.Expect(cj.Spec.JobTemplate.Spec.BackoffLimit).To(gomega.Equal(ptr.To(int32(0))))
	pod := cj.Spec.JobTemplate.Spec.Template.Spec
	g.Expect(pod.RestartPolicy).To(gomega.Equal(corev1.RestartPolicyNever))
	g.Expect(pod.AutomountServiceAccountToken).To(gomega.Equal(ptr.To(false)))
	g.Expect(pod.ServiceAccountName).To(gomega.BeEmpty())
	g.Expect(pod.SecurityContext.RunAsNonRoot).To(gomega.Equal(ptr.To(true)))
	g.Expect(pod.SecurityContext.SeccompProfile.Type).To(gomega.Equal(corev1.SeccompProfileTypeRuntimeDefault))
	g.Expect(pod.Containers).To(gomega.HaveLen(1))
	c := pod.Containers[0]
	g.Expect(c.Name).To(gomega.Equal("sumo"))
	g.Expect(c.Image).To(gomega.Equal(image))
	g.Expect(c.Command).To(gomega.BeEmpty())
	g.Expect(c.Args).To(gomega.Equal([]string{"sumo"}))
	g.Expect(c.EnvFrom).To(gomega.BeEmpty())
	g.Expect(c.Resources.Requests.Cpu().String()).To(gomega.Equal("50m"))
	g.Expect(c.Resources.Requests.Memory().String()).To(gomega.Equal("64Mi"))
	g.Expect(c.Resources.Limits.Cpu().String()).To(gomega.Equal("200m"))
	g.Expect(c.Resources.Limits.Memory().String()).To(gomega.Equal("256Mi"))
	g.Expect(c.SecurityContext.AllowPrivilegeEscalation).To(gomega.Equal(ptr.To(false)))
	g.Expect(c.SecurityContext.ReadOnlyRootFilesystem).To(gomega.Equal(ptr.To(true)))
	g.Expect(c.SecurityContext.Capabilities.Drop).To(gomega.Equal([]corev1.Capability{"ALL"}))
	g.Expect(pod.Volumes).To(gomega.Equal([]corev1.Volume{{Name: "tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}))
	g.Expect(c.VolumeMounts).To(gomega.Equal([]corev1.VolumeMount{{Name: "tmp", MountPath: "/tmp"}}))
	g.Expect(c.Env).To(gomega.ConsistOf(
		secretEnv("SUMO_ACCESS_ID", "segment-bridge-sumo-config", "SUMO_ACCESS_ID"),
		secretEnv("SUMO_ACCESS_KEY", "segment-bridge-sumo-config", "SUMO_ACCESS_KEY"),
		secretEnv("SEGMENT_WRITE_KEY", "segment-bridge-config", "SEGMENT_WRITE_KEY"),
		secretEnv("SEGMENT_BATCH_API", "segment-bridge-config", "SEGMENT_BATCH_API"),
	))
	actualHourly := &batchv1.CronJob{}
	g.Expect(r.Get(context.Background(), client.ObjectKeyFromObject(hourly), actualHourly)).To(gomega.Succeed())
	g.Expect(actualHourly.Spec.Schedule).To(gomega.Equal("0 * * * *"))
	g.Expect(actualHourly.Spec.JobTemplate.Spec.Template.Spec.ServiceAccountName).To(gomega.Equal("segment-bridge"))
	g.Expect(actualHourly.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Env).To(gomega.ContainElement(corev1.EnvVar{Name: "HTTP_PROXY", Value: "http://hourly-only"}))
	g.Expect(actualHourly.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU]).To(gomega.Equal(resource.MustParse("900m")))
}

func secretEnv(name, secret, key string) corev1.EnvVar {
	return corev1.EnvVar{Name: name, ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: secret}, Key: key}}}
}

func TestSumoSegmentSecretPrecedence(t *testing.T) {
	for _, tc := range []struct{ name, config, wantSecret, wantKey string }{
		{"external key", `"segmentKeySecretRef":{"name":"segment-write-key","key":"external-key"}`, "segment-write-key", "external-key"},
		{"inline wins", `"segmentKey":"inline","segmentKeySecretRef":{"name":"segment-write-key","key":"external-key"}`, "segment-bridge-config", "SEGMENT_WRITE_KEY"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			r, owner := sumoTestReconciler(t)
			r.ObjectStore = &fakeManifestSource{objects: []client.Object{getSegmentBridgeCronJob(t)}}
			applySumoTestManifests(t, r, owner, sumoSpec(t, `{"sumo":{"enabled":true},`+tc.config+`}`))
			cj := &batchv1.CronJob{}
			g.Expect(r.Get(context.Background(), client.ObjectKey{Namespace: "segment-bridge", Name: "segment-bridge-sumo"}, cj)).To(gomega.Succeed())
			g.Expect(cj.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Env).To(gomega.ContainElement(secretEnv("SEGMENT_WRITE_KEY", tc.wantSecret, tc.wantKey)))
		})
	}
}

func TestSumoReconcileUpdatesAndCleanup(t *testing.T) {
	for _, disabled := range []string{`{}`, `{"sumo":{"enabled":false}}`} {
		t.Run(disabled, func(t *testing.T) {
			g := gomega.NewWithT(t)
			r, owner := sumoTestReconciler(t)
			hourly := getSegmentBridgeCronJob(t)
			r.ObjectStore = &fakeManifestSource{objects: []client.Object{hourly}}
			applySumoTestManifests(t, r, owner, sumoSpec(t, `{"sumo":{"enabled":true}}`))
			unrelated := hourly.DeepCopy()
			unrelated.Name = "unrelated"
			unrelated.ResourceVersion = ""
			unrelated.OwnerReferences = nil // Matching labels alone never authorize cleanup.
			g.Expect(r.Create(context.Background(), unrelated)).To(gomega.Succeed())
			wrongOwner := unrelated.DeepCopy()
			wrongOwner.Name = "wrong-owner"
			wrongOwner.ResourceVersion = ""
			wrongOwner.OwnerReferences = []metav1.OwnerReference{{APIVersion: konfluxv1alpha1.GroupVersion.String(), Kind: "KonfluxSegmentBridge", Name: owner.Name, UID: "another-owner", Controller: ptr.To(true)}}
			g.Expect(r.Create(context.Background(), wrongOwner)).To(gomega.Succeed())
			hourly.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Image = "quay.io/konflux-ci/segment-bridge:updated"
			applySumoTestManifests(t, r, owner, sumoSpec(t, `{"sumo":{"enabled":true,"suspend":true}}`))
			cj := &batchv1.CronJob{}
			sumoKey := client.ObjectKey{Namespace: "segment-bridge", Name: "segment-bridge-sumo"}
			g.Expect(r.Get(context.Background(), sumoKey, cj)).To(gomega.Succeed())
			g.Expect(cj.Spec.Suspend).To(gomega.Equal(ptr.To(true)))
			g.Expect(cj.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Image).To(gomega.Equal("quay.io/konflux-ci/segment-bridge:updated"))
			applySumoTestManifests(t, r, owner, sumoSpec(t, `{"sumo":{"enabled":true}}`))
			g.Expect(r.Get(context.Background(), sumoKey, cj)).To(gomega.Succeed())
			g.Expect(cj.Spec.Suspend).To(gomega.Equal(ptr.To(false)))
			applySumoTestManifests(t, r, owner, sumoSpec(t, disabled))
			g.Expect(apierrors.IsNotFound(r.Get(context.Background(), sumoKey, cj))).To(gomega.BeTrue())
			jobs := &batchv1.CronJobList{}
			g.Expect(r.List(context.Background(), jobs)).To(gomega.Succeed())
			g.Expect(jobs.Items).To(gomega.HaveLen(3))
			for _, name := range []string{"segment-bridge", "unrelated", "wrong-owner"} {
				g.Expect(r.Get(context.Background(), client.ObjectKey{Namespace: "segment-bridge", Name: name}, &batchv1.CronJob{})).To(gomega.Succeed())
			}
		})
	}
}

func TestSumoRequiresBundledImage(t *testing.T) {
	for _, fixture := range []string{"no CronJob", "no container", "empty image"} {
		t.Run(fixture, func(t *testing.T) {
			g := gomega.NewWithT(t)
			source := &fakeManifestSource{}
			if fixture != "no CronJob" {
				cj := getSegmentBridgeCronJob(t)
				if fixture == "no container" {
					cj.Spec.JobTemplate.Spec.Template.Spec.Containers = nil
				} else {
					cj.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Image = ""
				}
				source.objects = []client.Object{cj}
			}
			r, owner := sumoTestReconciler(t)
			r.ObjectStore = source
			tc := tracking.NewClientWithOwnership(r.Client, tracking.OwnershipConfig{Owner: owner, OwnerLabelKey: constant.KonfluxOwnerLabel, FieldManager: FieldManager})
			g.Expect(r.applyManifests(context.Background(), tc, sumoSpec(t, `{"sumo":{"enabled":true}}`))).To(gomega.MatchError(gomega.ContainSubstring("bundled segment-bridge container image")))
		})
	}
}

func TestSumoDisableCleansUpWithMissingSegmentSecret(t *testing.T) {
	g := gomega.NewWithT(t)
	r, owner := sumoTestReconciler(t)
	r.ObjectStore = &fakeManifestSource{objects: []client.Object{getSegmentBridgeCronJob(t)}}
	applySumoTestManifests(t, r, owner, sumoSpec(t, `{"sumo":{"enabled":true}}`))
	owner.Spec = sumoSpec(t, `{"segmentKeySecretRef":{"name":"missing-write-key","key":"SEGMENT_WRITE_KEY"}}`)
	g.Expect(r.Update(context.Background(), owner)).To(gomega.Succeed())
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKey{Name: CRName}})
	g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("failed to resolve segmentKeySecretRef")))
	g.Expect(apierrors.IsNotFound(r.Get(context.Background(), client.ObjectKey{Namespace: "segment-bridge", Name: "segment-bridge-sumo"}, &batchv1.CronJob{}))).To(gomega.BeTrue())
	g.Expect(r.Get(context.Background(), client.ObjectKey{Namespace: "segment-bridge", Name: "segment-bridge"}, &batchv1.CronJob{})).To(gomega.Succeed())
}
