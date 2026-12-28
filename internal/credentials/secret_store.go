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

package credentials

import (
	"context"
	"sync"

	"github.com/cockroachdb/errors"
	corev1api "k8s.io/api/core/v1"
	kbclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/velero-io/velero/pkg/util/kube"
)

// SecretStore defines operations for interacting with credentials
// that are stored in memory cache and additionally in external Secret.
type SecretStore interface {
	// Get returns the secret key defined by the given selector
	Get(ctx context.Context, selector *corev1api.SecretKeySelector) (string, error)

	// Update the credentials in memory cache
	Update(selector *corev1api.SecretKeySelector, value []byte, pinned bool)

	// Remove removes the selected credentials from the store
	Remove(selector *corev1api.SecretKeySelector)
}

type memoryStore struct {
	value  []byte
	pinned bool
}

type namespacedSecretStore struct {
	client      kbclient.Client
	namespace   string
	memoryStore sync.Map
}

// NewNamespacedSecretStore returns a SecretStore which can interact with credentials
// for the given namespace.
func NewNamespacedSecretStore(client kbclient.Client, namespace string) (SecretStore, error) {
	return &namespacedSecretStore{
		client:    client,
		namespace: namespace,
	}, nil
}

// Get returns the secret key defined by the given selector.
func (n *namespacedSecretStore) Get(ctx context.Context, selector *corev1api.SecretKeySelector) (string, error) {
	var memStore *memoryStore
	if mem, found := n.memoryStore.Load(*selector); !found {
		return "", errors.Errorf("secret %s with key %s is not found in store", selector.Name, selector.Key)
	} else {
		memStore = mem.(*memoryStore)
	}

	if memStore.pinned {
		return string(memStore.value), nil
	}

	if creds, err := kube.GetSecretKey(ctx, n.client, n.namespace, selector); err == kube.SecretNotFoundErr || err == kube.SecretKeyNotFoundErr {
		return string(creds), nil
	} else if err != nil {
		return "", errors.Wrap(err, "unable to get key for secret")
	} else {
		return string(memStore.value), nil
	}
}

func (n *namespacedSecretStore) Update(selector *corev1api.SecretKeySelector, value []byte, pinned bool) {
	n.memoryStore.Store(*selector, &memoryStore{
		value:  value,
		pinned: pinned,
	})
}

func (n *namespacedSecretStore) Remove(selector *corev1api.SecretKeySelector) {
	n.memoryStore.Delete(*selector)
}
