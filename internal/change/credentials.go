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

package change

import (
	"context"
	"errors"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/kslip-dev/kslip/api/v1alpha1"
)

// DefaultGitCredentialsKey is the Secret key read when a reference omits Key.
const DefaultGitCredentialsKey = "authorization-header"

// ErrInvalidCredentials reports a missing or malformed Git credentials Secret.
var ErrInvalidCredentials = errors.New("invalid Git credentials")

// ValidateGitCredentialsRef checks a Secret reference before dispatch.
func ValidateGitCredentialsRef(ref *v1.GitCredentialsReference) error {
	if ref == nil {
		return nil
	}
	if problems := validation.IsDNS1123Subdomain(ref.Name); len(problems) != 0 {
		return fmt.Errorf("gitCredentialsSecretRef.name: %s", strings.Join(problems, ", "))
	}
	if ref.Key != "" {
		if problems := validation.IsConfigMapKey(ref.Key); len(problems) != 0 {
			return fmt.Errorf("gitCredentialsSecretRef.key: %s", strings.Join(problems, ", "))
		}
	}
	return nil
}

// ResolveGitCredentials reads the same-namespace Secret named by ref and
// returns its HTTP Authorization header value. It returns ErrInvalidCredentials
// without including Secret contents when the Secret or key is missing or
// malformed.
func ResolveGitCredentials(
	ctx context.Context, reader client.Reader, namespace string, ref *v1.GitCredentialsReference,
) (string, error) {
	if ref == nil {
		return "", nil
	}
	if err := ValidateGitCredentialsRef(ref); err != nil {
		return "", fmt.Errorf("%w: %w", ErrInvalidCredentials, err)
	}
	secret := &corev1.Secret{}
	if err := reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: ref.Name}, secret); err != nil {
		if apierrors.IsNotFound(err) {
			return "", fmt.Errorf("%w: Secret %q does not exist", ErrInvalidCredentials, ref.Name)
		}
		return "", fmt.Errorf("read Git credentials Secret %q: %w", ref.Name, err)
	}
	key := ref.Key
	if key == "" {
		key = DefaultGitCredentialsKey
	}
	raw, found := secret.Data[key]
	if !found {
		return "", fmt.Errorf("%w: Secret %q has no key %q", ErrInvalidCredentials, ref.Name, key)
	}
	header := strings.TrimRight(string(raw), "\r\n")
	if header == "" || strings.ContainsAny(header, "\r\n\x00") || !strings.Contains(header, ":") {
		return "", fmt.Errorf("%w: Secret %q key %q must hold a single HTTP header line", ErrInvalidCredentials, ref.Name, key)
	}
	return header, nil
}
