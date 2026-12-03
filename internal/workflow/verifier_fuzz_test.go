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
	"net/url"
	"strconv"
	"strings"
	"testing"
)

func FuzzVerifierPodOptionsValidate(f *testing.F) {
	digest := "registry.example.com/fetch@sha256:" + strings.Repeat("a", 64)
	f.Add("gvisor", "https://source.example:8443", digest, "bundle-reader", "source-ca")
	f.Add("", "http://source.example", digest, "bundle-reader", "")
	f.Add("", "https://source.example:65536", digest, "bundle-reader", "")
	f.Add("", "https://source.example:0", digest, "bundle-reader", "")
	f.Add("", "https://source.example:", digest, "bundle-reader", "")
	f.Add("", "https://user:pass@source.example", digest, "bundle-reader", "")
	f.Add("bad name", "", "", "", "")

	f.Fuzz(func(t *testing.T, runtimeClass, sourceURL, sourceImage, sourceAccount, sourceCA string) {
		opts := VerifierPodOptions{
			RuntimeClassName: runtimeClass,
			SourceURL:        sourceURL,
			SourceImage:      sourceImage,
			SourceAccount:    sourceAccount,
			SourceCA:         sourceCA,
		}
		if err := opts.Validate(); err != nil {
			return
		}
		if sourceURL == "" {
			if sourceImage != "" || sourceAccount != "" || sourceCA != "" {
				t.Fatalf("Validate accepted partial source config: %+v", opts)
			}
			return
		}
		parsed, err := url.Parse(sourceURL)
		if err != nil {
			t.Fatalf("Validate accepted unparseable URL %q: %v", sourceURL, err)
		}
		if parsed.Scheme != "https" || parsed.Hostname() == "" || parsed.User != nil {
			t.Fatalf("Validate accepted non-HTTPS or credentialed URL %q", sourceURL)
		}
		if portText := parsed.Port(); portText != "" {
			port, err := strconv.Atoi(portText)
			if err != nil || port < 1 || port > 65535 {
				t.Fatalf("Validate accepted invalid port in URL %q", sourceURL)
			}
		}
		if !strings.Contains(sourceImage, "@sha256:") || sourceAccount == "" {
			t.Fatalf("Validate accepted untrusted source image or empty account: %+v", opts)
		}
	})
}

func FuzzValidateVerifiersAndEscapeJobEnv(f *testing.F) {
	f.Add("go-pubsub", "registry.example.com/verify@sha256:"+strings.Repeat("b", 64), "hello $(SECRET) $$world")
	f.Add("BadName", "registry.example.com/verify:latest", "$FOO")
	f.Add("", "", "")

	f.Fuzz(func(t *testing.T, name, image, envVal string) {
		if err := ValidateVerifiers(map[string]string{name: image}); err == nil {
			if !strings.Contains(image, "@sha256:") {
				t.Fatalf("ValidateVerifiers accepted non-digest image %q", image)
			}
		}

		escaped := escapeJobEnv(envVal)
		// Every dollar sign in the escaped string must appear in pairs so
		// Kubernetes container env expansion never interprets $(VAR) references.
		for i := 0; i < len(escaped); i++ {
			if escaped[i] != '$' {
				continue
			}
			if i+1 >= len(escaped) || escaped[i+1] != '$' {
				t.Fatalf("escapeJobEnv(%q) left an unescaped $ in %q", envVal, escaped)
			}
			i++
		}
	})
}
