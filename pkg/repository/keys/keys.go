/*
Copyright the Velero contributors.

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

//nolint:gosec // Internal call. No need to check.
package keys

import (
	corev1api "k8s.io/api/core/v1"

	velerov1api "github.com/velero-io/velero/pkg/apis/velero/v1"
	"github.com/velero-io/velero/pkg/builder"
)

const (
	credentialsSecretName = "velero-repo-credentials"
	credentialsKey        = "repository-password"

	DefaultCredentials = "static-passw0rd"
)

// RepoKeySelector returns the SecretKeySelector which can be used to fetch
// the backup repository key.
func RepoSecretSelector(repoKey string, storageFormat velerov1api.StorageFormat) *corev1api.SecretKeySelector {
	switch storageFormat {
	case velerov1api.BackupStorageFormat10:
		return builder.ForSecretKeySelector(credentialsSecretName, credentialsKey).Result()
	case velerov1api.BackupStorageFormat20:
		return builder.ForSecretKeySelector(credentialsSecretName, repoKey).Result()
	default:
		return nil
	}
}
