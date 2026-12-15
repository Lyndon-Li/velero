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

package persistence

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	velerov1api "github.com/velero-io/velero/pkg/apis/velero/v1"
	"github.com/velero-io/velero/pkg/encryption"
	corev1api "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type rsdSecretStoreFunc func(context.Context, *corev1api.SecretKeySelector) (string, error)

func (f rsdSecretStoreFunc) Get(ctx context.Context, selector *corev1api.SecretKeySelector) (string, error) {
	return f(ctx, selector)
}

func newRSDTestLocation() *velerov1api.BackupStorageLocation {
	return &velerov1api.BackupStorageLocation{
		ObjectMeta: metav1.ObjectMeta{Namespace: "velero", Name: "example-bsl"},
		Spec: velerov1api.BackupStorageLocationSpec{
			StorageFormat: velerov1api.BackupStorageFormat20,
			Encryption: &velerov1api.BSLEncryptionConfig{
				SecretName: "backup-passphrases",
			},
		},
	}
}

func TestCreateRSDForBSL(t *testing.T) {
	location := newRSDTestLocation()

	t.Run("creates a descriptor and wraps a BMK with the BSL passphrase", func(t *testing.T) {
		const passphrase = "test backup passphrase"
		ctx := t.Context()
		store := rsdSecretStoreFunc(func(requestCtx context.Context, selector *corev1api.SecretKeySelector) (string, error) {
			require.Equal(t, ctx, requestCtx)
			require.Equal(t, "backup-passphrases", selector.Name)
			require.Equal(t, "example-bsl", selector.Key)
			return passphrase, nil
		})
		rsd, err := CreateRSDForBSL(ctx, location, store)
		require.NoError(t, err)
		require.NotNil(t, rsd)
		require.Equal(t, string(velerov1api.BackupStorageFormat20), rsd.FormatVersion)
		id, err := uuid.Parse(rsd.BSLID)
		require.NoError(t, err)
		require.Equal(t, uuid.Version(4), id.Version())
		require.Equal(t, headerChecksum(rsd), rsd.HeaderChecksum)

		envelope := encryption.EncryptionEnvelope{
			WrappedKey:     rsd.Encryption[0].WrappedKey,
			KeyFingerprint: rsd.Encryption[0].KeyFingerprint,
			Salt:           rsd.Encryption[0].Salt,
		}
		bmk, err := encryption.ExtractBMKFromEnvelope(envelope, passphrase, encryption.CreateBMKAAD(rsd.BSLID))
		require.NoError(t, err)
		require.Len(t, bmk, 32)
	})

	for _, tc := range []struct {
		name    string
		modify  func(*velerov1api.BackupStorageLocationSpec)
		wantErr string
	}{
		{"legacy storage format", func(spec *velerov1api.BackupStorageLocationSpec) {
			spec.StorageFormat = velerov1api.BackupStorageFormat10
		}, "backup storage format"},
		{"missing encryption config", func(spec *velerov1api.BackupStorageLocationSpec) {
			spec.Encryption = nil
		}, "encryption configurations are empty"},
		{"missing Secret name", func(spec *velerov1api.BackupStorageLocationSpec) {
			spec.Encryption.SecretName = ""
		}, "encryption secret name is empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			invalid := location.DeepCopy()
			tc.modify(&invalid.Spec)
			store := rsdSecretStoreFunc(func(context.Context, *corev1api.SecretKeySelector) (string, error) {
				t.Fatal("invalid location should be rejected before reading the passphrase")
				return "", nil
			})
			rsd, err := CreateRSDForBSL(t.Context(), invalid, store)
			require.ErrorContains(t, err, tc.wantErr)
			require.Nil(t, rsd)
		})
	}

	t.Run("preserves Secret lookup errors", func(t *testing.T) {
		lookupErr := errors.New("Secret lookup failed")
		store := rsdSecretStoreFunc(func(context.Context, *corev1api.SecretKeySelector) (string, error) { return "", lookupErr })
		rsd, err := CreateRSDForBSL(t.Context(), location, store)
		require.ErrorIs(t, err, lookupErr)
		require.ErrorContains(t, err, "backup-passphrases")
		require.Nil(t, rsd)
	})

	t.Run("rejects an empty passphrase", func(t *testing.T) {
		store := rsdSecretStoreFunc(func(context.Context, *corev1api.SecretKeySelector) (string, error) { return "", nil })
		rsd, err := CreateRSDForBSL(t.Context(), location, store)
		require.ErrorContains(t, err, "passphrase is empty")
		require.Nil(t, rsd)
	})
}

func newRSDVerificationFixture(t *testing.T, passphrase string) *velerov1api.BackupStorageLocation {
	t.Helper()
	location := newRSDTestLocation()
	store := rsdSecretStoreFunc(func(context.Context, *corev1api.SecretKeySelector) (string, error) { return passphrase, nil })
	rsd, err := CreateRSDForBSL(t.Context(), location, store)
	require.NoError(t, err)
	location.Status.StorageDescriptor = rsd
	return location
}

func TestVerifyRSDByBSL(t *testing.T) {
	const passphrase = "test backup passphrase"
	location := newRSDVerificationFixture(t, passphrase)

	t.Run("verifies the status descriptor with the BSL passphrase", func(t *testing.T) {
		ctx := t.Context()
		store := rsdSecretStoreFunc(func(requestCtx context.Context, selector *corev1api.SecretKeySelector) (string, error) {
			require.Equal(t, ctx, requestCtx)
			require.Equal(t, "backup-passphrases", selector.Name)
			require.Equal(t, "example-bsl", selector.Key)
			return passphrase, nil
		})
		require.NoError(t, VerifyRSDByBSL(ctx, location, store))
	})

	t.Run("rejects a descriptor whose format differs from the BSL", func(t *testing.T) {
		invalid := location.DeepCopy()
		rsd := invalid.Status.StorageDescriptor
		rsd.FormatVersion = string(velerov1api.BackupStorageFormat10)
		rsd.HeaderChecksum = headerChecksum(rsd)
		store := rsdSecretStoreFunc(func(context.Context, *corev1api.SecretKeySelector) (string, error) { return passphrase, nil })
		require.ErrorContains(t, VerifyRSDByBSL(t.Context(), invalid, store), `RSD format version "1.0.0" does not match expected version "2.0.0"`)
	})

	for _, tc := range []struct {
		name    string
		modify  func(*velerov1api.BackupStorageLocation)
		wantErr string
	}{
		{"legacy storage format", func(bsl *velerov1api.BackupStorageLocation) {
			bsl.Spec.StorageFormat = velerov1api.BackupStorageFormat10
		}, "backup storage format"},
		{"missing encryption config", func(bsl *velerov1api.BackupStorageLocation) {
			bsl.Spec.Encryption = nil
		}, "encryption configurations are empty"},
		{"missing Secret name", func(bsl *velerov1api.BackupStorageLocation) {
			bsl.Spec.Encryption.SecretName = ""
		}, "encryption secret name is empty"},
		{"missing status descriptor", func(bsl *velerov1api.BackupStorageLocation) {
			bsl.Status.StorageDescriptor = nil
		}, "RSD is empty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			invalid := location.DeepCopy()
			tc.modify(invalid)
			store := rsdSecretStoreFunc(func(context.Context, *corev1api.SecretKeySelector) (string, error) {
				t.Fatal("invalid BSL should be rejected before reading the passphrase")
				return "", nil
			})
			require.ErrorContains(t, VerifyRSDByBSL(t.Context(), invalid, store), tc.wantErr)
		})
	}

	t.Run("preserves Secret lookup errors", func(t *testing.T) {
		lookupErr := errors.New("Secret lookup failed")
		store := rsdSecretStoreFunc(func(context.Context, *corev1api.SecretKeySelector) (string, error) { return "", lookupErr })
		err := VerifyRSDByBSL(t.Context(), location, store)
		require.ErrorIs(t, err, lookupErr)
		require.ErrorContains(t, err, "backup-passphrases")
	})

	t.Run("rejects the wrong passphrase", func(t *testing.T) {
		store := rsdSecretStoreFunc(func(context.Context, *corev1api.SecretKeySelector) (string, error) { return "wrong passphrase", nil })
		require.ErrorContains(t, VerifyRSDByBSL(t.Context(), location, store), "error unwrapping BMK")
	})

	t.Run("rejects a corrupt descriptor before unwrapping the BMK", func(t *testing.T) {
		invalid := location.DeepCopy()
		invalid.Status.StorageDescriptor.BSLID = "changed-id"
		store := rsdSecretStoreFunc(func(context.Context, *corev1api.SecretKeySelector) (string, error) { return "wrong passphrase", nil })
		require.ErrorContains(t, VerifyRSDByBSL(t.Context(), invalid, store), "RSD header checksum mismatch")
	})

	t.Run("rejects a changed BSL ID even with a valid checksum", func(t *testing.T) {
		invalid := location.DeepCopy()
		rsd := invalid.Status.StorageDescriptor
		rsd.BSLID = "different-bsl"
		rsd.HeaderChecksum = headerChecksum(rsd)
		store := rsdSecretStoreFunc(func(context.Context, *corev1api.SecretKeySelector) (string, error) { return passphrase, nil })
		require.ErrorContains(t, VerifyRSDByBSL(t.Context(), invalid, store), "error unwrapping BMK")
	})
}

func TestVerifyRSDFromFile(t *testing.T) {
	const passphrase = "test backup passphrase\n"
	location := newRSDVerificationFixture(t, passphrase)
	validJSON, err := json.Marshal(location.Status.StorageDescriptor)
	require.NoError(t, err)

	unsupported := location.Status.StorageDescriptor.DeepCopy()
	unsupported.FormatVersion = "3.0.0"
	unsupported.HeaderChecksum = headerChecksum(unsupported)
	unsupportedJSON, err := json.Marshal(unsupported)
	require.NoError(t, err)

	corrupt := location.Status.StorageDescriptor.DeepCopy()
	corrupt.Encryption[0].WrappedKey += "x"
	corruptJSON, err := json.Marshal(corrupt)
	require.NoError(t, err)

	badFingerprint := location.Status.StorageDescriptor.DeepCopy()
	badFingerprint.Encryption[0].KeyFingerprint = "incorrect-fingerprint"
	badFingerprint.HeaderChecksum = headerChecksum(badFingerprint)
	fingerprintJSON, err := json.Marshal(badFingerprint)
	require.NoError(t, err)

	for _, tc := range []struct {
		name       string
		descriptor []byte
		passphrase []byte
		wantErr    string
	}{
		{"valid descriptor and exact passphrase bytes", validJSON, []byte(passphrase), ""},
		{"unsupported descriptor version", unsupportedJSON, []byte(passphrase), `RSD format version "3.0.0" does not match expected version "2.0.0"`},
		{"missing descriptor file", nil, []byte(passphrase), "error reading RSD file"},
		{"invalid JSON", []byte("{"), []byte(passphrase), "error unmarshalling RSD file"},
		{"missing passphrase file", validJSON, nil, "error reading passphrase file"},
		{"empty passphrase file", validJSON, []byte{}, "passphrase is empty"},
		{"wrong passphrase", validJSON, []byte("wrong passphrase"), "error unwrapping BMK"},
		{"checksum mismatch", corruptJSON, []byte(passphrase), "RSD header checksum mismatch"},
		{"fingerprint mismatch", fingerprintJSON, []byte(passphrase), "BMK fingerprint mismatch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			rsdPath := filepath.Join(dir, "velero-storage.json")
			passphrasePath := filepath.Join(dir, "passphrase")
			if tc.descriptor != nil {
				require.NoError(t, os.WriteFile(rsdPath, tc.descriptor, 0600))
			}
			if tc.passphrase != nil {
				require.NoError(t, os.WriteFile(passphrasePath, tc.passphrase, 0600))
			}
			err := VerifyRSDFromFile(rsdPath, passphrasePath)
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}
		})
	}
}

func TestRSDHeaderChecksum(t *testing.T) {
	rsd := &velerov1api.StorageDescriptor{
		FormatVersion:  "2.0.0",
		BSLID:          "example-bsl",
		HeaderChecksum: "old-checksum",
		Encryption: []velerov1api.EncryptionEnvelope{
			{
				WrappedKey:     "example-key",
				KeyFingerprint: "example-fingerprint",
				Salt:           "example-salt",
			},
		},
	}
	require.Equal(t, "sha256:82245d82b7f68b0e101d680d801622480c1dae5072d290ac5deb257c734947d3", headerChecksum(rsd))
}

func TestRSDHeaderChecksumPreservesFieldBoundaries(t *testing.T) {
	first := &velerov1api.StorageDescriptor{FormatVersion: "ab", BSLID: "c"}
	second := &velerov1api.StorageDescriptor{FormatVersion: "a", BSLID: "bc"}
	require.NotEqual(t, headerChecksum(first), headerChecksum(second))
}
