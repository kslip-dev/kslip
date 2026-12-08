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
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	sourceDirectory = "/kslip/input"

	// DefaultVerifierJobTTLSeconds is the default retention window for finished
	// verifier Jobs before Kubernetes deletes them and their Pods.
	DefaultVerifierJobTTLSeconds int32 = 300
)

// VerifierPodOptions holds operator-controlled settings for verifier Jobs.
type VerifierPodOptions struct {
	RuntimeClassName string
	SourceURL        string
	SourceImage      string
	SourceAccount    string
	SourceCA         string
	JobTTLSeconds    *int32
}

// Validate rejects invalid verifier Job settings or partially configured source
// delivery before the controller starts.
func (o VerifierPodOptions) Validate() error {
	if o.JobTTLSeconds != nil && *o.JobTTLSeconds < 0 {
		return errors.New("verifier job TTL must be zero or greater")
	}
	for _, name := range []string{o.RuntimeClassName, o.SourceAccount, o.SourceCA} {
		if name != "" && len(validation.IsDNS1123Subdomain(name)) != 0 {
			return fmt.Errorf("invalid verifier Kubernetes resource name %q", name)
		}
	}
	if o.SourceURL == "" && o.SourceImage == "" && o.SourceAccount == "" && o.SourceCA == "" {
		return nil
	}
	endpoint, err := url.Parse(o.SourceURL)
	if err != nil || endpoint.Scheme != "https" || endpoint.Hostname() == "" || endpoint.User != nil ||
		(endpoint.Path != "" && endpoint.Path != "/") || endpoint.ForceQuery || endpoint.RawQuery != "" || endpoint.Fragment != "" ||
		strings.HasSuffix(endpoint.Host, ":") {
		return errors.New("verifier source requires an HTTPS origin")
	}
	if portText := endpoint.Port(); portText != "" {
		port, err := strconv.Atoi(portText)
		if err != nil || port < 1 || port > 65535 {
			return errors.New("verifier source requires a valid HTTPS port")
		}
	}
	if !immutableImage.MatchString(o.SourceImage) || o.SourceAccount == "" {
		return errors.New("verifier source requires a digest-pinned init image and a dedicated ServiceAccount name")
	}
	return nil
}

func (o VerifierPodOptions) jobTTLSeconds() int32 {
	if o.JobTTLSeconds != nil && *o.JobTTLSeconds >= 0 {
		return *o.JobTTLSeconds
	}
	return DefaultVerifierJobTTLSeconds
}

func (o VerifierPodOptions) configure(template *corev1.PodTemplateSpec, candidate bool) {
	pod := &template.Spec
	template.Labels = map[string]string{"kslip.dev/component": "verifier"}
	if o.RuntimeClassName != "" {
		pod.RuntimeClassName = new(o.RuntimeClassName)
	}
	if !candidate || o.SourceURL == "" {
		return
	}
	verifier := &pod.Containers[0]
	pod.ServiceAccountName = o.SourceAccount
	pod.SecurityContext.FSGroup = new(int64(65532))
	input := corev1.VolumeMount{Name: "source", MountPath: sourceDirectory}
	init := corev1.Container{
		Name: "fetch-source", Image: o.SourceImage, Args: []string{"fetch-source"},
		Env:             []corev1.EnvVar{{Name: "KSLIP_SOURCE_URL", Value: o.SourceURL}},
		SecurityContext: verifier.SecurityContext.DeepCopy(), Resources: *verifier.Resources.DeepCopy(),
		VolumeMounts: []corev1.VolumeMount{input, {Name: "source-token", MountPath: "/var/run/secrets/kslip-source", ReadOnly: true}},
	}
	for _, variable := range verifier.Env {
		switch variable.Name {
		case "KSLIP_RUN_UID", "KSLIP_CANDIDATE_COMMIT", "KSLIP_PARAM_SPECDIGESTSHA256":
			init.Env = append(init.Env, variable)
		}
	}
	init.SecurityContext.ReadOnlyRootFilesystem = new(true)
	input.ReadOnly = true
	verifier.VolumeMounts = append(verifier.VolumeMounts, input)
	pod.Volumes = []corev1.Volume{
		{Name: "source", EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: new(resource.MustParse("512Mi"))}},
		{Name: "source-token", Projected: &corev1.ProjectedVolumeSource{
			DefaultMode: new(int32(0440)),
			Sources: []corev1.VolumeProjection{{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
				Audience: "kslip-source", ExpirationSeconds: new(int64(600)), Path: "token",
			}}},
		}},
	}
	if o.SourceCA != "" {
		const certDir = "/var/run/kslip-source-tls"
		init.Env = append(init.Env, corev1.EnvVar{Name: "KSLIP_SOURCE_CA_FILE", Value: certDir + "/ca.crt"})
		init.VolumeMounts = append(init.VolumeMounts, corev1.VolumeMount{Name: "source-ca", MountPath: certDir, ReadOnly: true})
		pod.Volumes = append(pod.Volumes, corev1.Volume{
			Name:      "source-ca",
			ConfigMap: &corev1.ConfigMapVolumeSource{Name: o.SourceCA, Items: []corev1.KeyToPath{{Key: "ca.crt", Path: "ca.crt"}}},
		})
	}
	pod.InitContainers = []corev1.Container{init}
}
