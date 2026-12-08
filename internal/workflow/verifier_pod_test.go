/*
Copyright The kslip Authors.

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

package workflow

import (
	"strings"
	"testing"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
)

func TestVerifierSourceIsolation(t *testing.T) {
	g := NewWithT(t)
	opts := VerifierPodOptions{RuntimeClassName: "gvisor", SourceURL: "https://source.example:8443",
		SourceImage:   testVerifierImagePrefix + strings.Repeat("a", 64),
		SourceAccount: "bundle-reader", SourceCA: "source-ca"}
	g.Expect(opts.Validate()).To(Succeed())
	s := runState{Reconciler: &Reconciler{VerifierPods: opts}, run: newVerifiedWorkflow("https://example.com/project")}
	evidence := &v1.WorkflowVerification{Image: testVerifierImagePrefix + strings.Repeat("b", 64), CandidateCommit: strings.Repeat("a", 40)}
	spec := s.run.Spec.Steps[1]
	spec.Verify.Params = map[string]string{"specDigestSha256": strings.Repeat("b", 64), "ignore": "data"}
	job := s.verifierJob(spec, evidence, client.ObjectKey{Name: "job"}, 60, spec.Verify.Params, nil, nil)
	g.Expect(job.Spec.Template.Labels).To(HaveKeyWithValue("kslip.dev/component", "verifier"))
	pod := job.Spec.Template.Spec
	g.Expect(pod.RuntimeClassName).To(HaveValue(Equal("gvisor")))
	g.Expect(pod.AutomountServiceAccountToken).To(HaveValue(BeFalse()))
	g.Expect(pod.ServiceAccountName).To(Equal("bundle-reader"))
	g.Expect(pod.InitContainers).To(HaveLen(1))
	init := pod.InitContainers[0]
	g.Expect(init.Image).To(Equal(opts.SourceImage))
	g.Expect(init.Args).To(Equal([]string{"fetch-source"}))
	g.Expect(init.VolumeMounts).To(HaveLen(3))
	g.Expect(init.Env).NotTo(ContainElement(HaveField("Name", "KSLIP_PARAM_IGNORE")))
	g.Expect(init.Env).To(ContainElement(corev1.EnvVar{Name: "KSLIP_RUN_UID", Value: string(s.run.UID)}))
	g.Expect(init.Env).To(ContainElement(corev1.EnvVar{Name: "KSLIP_SOURCE_URL", Value: opts.SourceURL}))
	g.Expect(pod.Containers[0].VolumeMounts).To(Equal([]corev1.VolumeMount{{Name: "source", MountPath: sourceDirectory, ReadOnly: true}}))
	projection := pod.Volumes[1].Projected.Sources[0].ServiceAccountToken
	g.Expect(projection.Audience).To(Equal("kslip-source"))
	g.Expect(projection.ExpirationSeconds).To(HaveValue(Equal(int64(600))))
	g.Expect(pod.Volumes[2].ConfigMap.Name).To(Equal("source-ca"))

	evidence.CandidateCommit = ""
	probe := s.verifierJob(spec, evidence, client.ObjectKey{Name: "job"}, 60, spec.Verify.Params, nil, nil).Spec.Template.Spec
	g.Expect(probe.InitContainers).To(BeEmpty())
	g.Expect(probe.ServiceAccountName).To(BeEmpty())
	g.Expect(probe.RuntimeClassName).To(HaveValue(Equal("gvisor")))

	s.VerifierPods = VerifierPodOptions{}
	evidence.CandidateCommit = strings.Repeat("a", 40)
	plainJob := s.verifierJob(spec, evidence, client.ObjectKey{Name: "job"}, 60, spec.Verify.Params, nil, nil)
	g.Expect(plainJob.Spec.TTLSecondsAfterFinished).To(HaveValue(Equal(DefaultVerifierJobTTLSeconds)))
	plain := plainJob.Spec.Template.Spec
	g.Expect(plain.InitContainers).To(BeEmpty())
	g.Expect(plain.Volumes).To(BeEmpty())
	g.Expect(plain.RuntimeClassName).To(BeNil())

	s.VerifierPods = VerifierPodOptions{JobTTLSeconds: new(int32(0))}
	zeroTTL := s.verifierJob(spec, evidence, client.ObjectKey{Name: "job"}, 60, spec.Verify.Params, nil, nil)
	g.Expect(zeroTTL.Spec.TTLSecondsAfterFinished).To(HaveValue(Equal(int32(0))))

	s.VerifierPods = VerifierPodOptions{JobTTLSeconds: new(int32(900))}
	customTTL := s.verifierJob(spec, evidence, client.ObjectKey{Name: "job"}, 60, spec.Verify.Params, nil, nil)
	g.Expect(customTTL.Spec.TTLSecondsAfterFinished).To(HaveValue(Equal(int32(900))))
}

func TestVerifierPodOptionsRejectIncompleteOrUntrustedSources(t *testing.T) {
	validImage := testVerifierImagePrefix + strings.Repeat("e", 64)
	for _, opts := range []VerifierPodOptions{
		{JobTTLSeconds: new(int32(-1))},
		{JobTTLSeconds: new(int32(-300))},
		{RuntimeClassName: "bad name"},
		{SourceImage: "registry/source:latest"},
		{SourceURL: "https://host", SourceImage: "registry/source:latest", SourceAccount: "reader"},
		{SourceURL: "http://host", SourceImage: validImage, SourceAccount: "reader"},
		{SourceURL: "https://user@host", SourceImage: validImage, SourceAccount: "reader"},
		{SourceURL: "https://host:0", SourceImage: validImage, SourceAccount: "reader"},
		{SourceURL: "https://host:65536", SourceImage: validImage, SourceAccount: "reader"},
		{SourceURL: "https://host:", SourceImage: validImage, SourceAccount: "reader"},
		{SourceURL: "https://host", SourceImage: validImage},
	} {
		NewWithT(t).Expect(opts.Validate()).NotTo(Succeed(), "%+v", opts)
	}
	for _, opts := range []VerifierPodOptions{
		{},
		{JobTTLSeconds: new(int32(0))},
		{JobTTLSeconds: new(int32(300))},
	} {
		NewWithT(t).Expect(opts.Validate()).To(Succeed(), "%+v", opts)
	}
}
