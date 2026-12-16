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
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"

	"github.com/cockroachdb/errors"
	"github.com/google/uuid"
	"github.com/velero-io/velero/internal/credentials"
	velerov1api "github.com/velero-io/velero/pkg/apis/velero/v1"
	"github.com/velero-io/velero/pkg/builder"
	"github.com/velero-io/velero/pkg/encryption"
)

func CreateRSDForBSL(ctx context.Context, location *velerov1api.BackupStorageLocation, secretStore credentials.SecretStore) (*velerov1api.StorageDescriptor, error) {
	if location.Spec.StorageFormat != velerov1api.BackupStorageFormat20 {
		return nil, errors.Errorf("RSD is not support by backup storage format %s", location.Spec.StorageFormat)
	}

	if location.Spec.Encryption == nil {
		return nil, errors.New("encryption configurations are empty")
	}

	if location.Spec.Encryption.SecretName == "" {
		return nil, errors.New("encryption secret name is empty")
	}

	passphrase, err := secretStore.Get(ctx, builder.ForSecretKeySelector(location.Spec.Encryption.SecretName, location.Name).Result())
	if err != nil {
		return nil, errors.Wrapf(err, "error getting passphrase from secret %s", location.Spec.Encryption.SecretName)
	}

	rsd := &velerov1api.StorageDescriptor{
		FormatVersion: string(location.Spec.StorageFormat),
		BSLID:         uuid.NewString(),
	}

	envelope, err := encryption.CreateBMKEnvelope(passphrase, encryption.CreateBMKAAD(rsd.BSLID))
	if err != nil {
		return nil, errors.Wrap(err, "error creating bmk envelope")
	}

	encryption := velerov1api.EncryptionEnvelope{
		KeyFingerprint: envelope.KeyFingerprint,
		Salt:           envelope.Salt,
		WrappedKey:     envelope.WrappedKey,
	}

	rsd.Encryption = []velerov1api.EncryptionEnvelope{encryption}
	rsd.HeaderChecksum = headerChecksum(rsd)

	return rsd, nil
}

func VerifyRSDByBSL(ctx context.Context, location *velerov1api.BackupStorageLocation, secretStore credentials.SecretStore) error {
	if err := verifyBSLEncryption(location); err != nil {
		return err
	}

	passphrase, err := secretStore.Get(ctx, builder.ForSecretKeySelector(location.Spec.Encryption.SecretName, location.Name).Result())
	if err != nil {
		return errors.Wrapf(err, "error getting passphrase from secret %s", location.Spec.Encryption.SecretName)
	}

	return verifyRSD(location.Status.StorageDescriptor, passphrase, location.Spec.StorageFormat)
}

func CreateDEKResourceForBSL(ctx context.Context, location *velerov1api.BackupStorageLocation, secretStore credentials.SecretStore) ([]byte, error) {
	if err := verifyBSLEncryption(location); err != nil {
		return nil, err
	}

	passphrase, err := secretStore.Get(ctx, builder.ForSecretKeySelector(location.Spec.Encryption.SecretName, location.Name).Result())
	if err != nil {
		return nil, errors.Wrapf(err, "error getting passphrase from secret %s", location.Spec.Encryption.SecretName)
	}

	bmk, err := extractBMKFromRSD(location.Status.StorageDescriptor, passphrase, location.Spec.StorageFormat)
	if err != nil {
		return nil, errors.Wrap(err, "error extracting bmk")
	}
	defer clear(bmk)

	return encryption.CreateDekResource(bmk, location.Status.StorageDescriptor.BSLID)
}

func CreateDEKRepoForBSL(ctx context.Context, location *velerov1api.BackupStorageLocation, secretStore credentials.SecretStore) ([]byte, error) {
	if err := verifyBSLEncryption(location); err != nil {
		return nil, err
	}

	passphrase, err := secretStore.Get(ctx, builder.ForSecretKeySelector(location.Spec.Encryption.SecretName, location.Name).Result())
	if err != nil {
		return nil, errors.Wrapf(err, "error getting passphrase from secret %s", location.Spec.Encryption.SecretName)
	}

	bmk, err := extractBMKFromRSD(location.Status.StorageDescriptor, passphrase, location.Spec.StorageFormat)
	if err != nil {
		return nil, errors.Wrap(err, "error extracting bmk")
	}
	defer clear(bmk)

	return encryption.CreateDekResource(bmk, location.Status.StorageDescriptor.BSLID)
}

func VerifyRSDFromFile(rsdFile string, passphraseFile string) error {
	data, err := os.ReadFile(rsdFile)
	if err != nil {
		return errors.Wrapf(err, "error reading RSD file %s", rsdFile)
	}

	rsd := velerov1api.StorageDescriptor{}
	if err = json.Unmarshal(data, &rsd); err != nil {
		return errors.Wrapf(err, "error unmarshalling RSD file %s", rsdFile)
	}

	passphrase, err := os.ReadFile(passphraseFile)
	if err != nil {
		return errors.Wrapf(err, "error reading passphrase file %s", passphraseFile)
	}

	return verifyRSD(&rsd, string(passphrase), velerov1api.BackupStorageFormat20)
}

func verifyBSLEncryption(location *velerov1api.BackupStorageLocation) error {
	if location.Spec.StorageFormat != velerov1api.BackupStorageFormat20 {
		return errors.Errorf("RSD is not support by backup storage format %s", location.Spec.StorageFormat)
	}

	if location.Spec.Encryption == nil {
		return errors.New("encryption configurations are empty")
	}

	if location.Spec.Encryption.SecretName == "" {
		return errors.New("encryption secret name is empty")
	}

	if location.Status.StorageDescriptor == nil {
		return errors.New("RSD is empty")
	}

	return nil
}

func headerChecksum(rsd *velerov1api.StorageDescriptor) string {
	digest := sha256.New()

	var length [8]byte
	for _, field := range []string{
		rsd.FormatVersion,
		rsd.BSLID,
		rsd.Encryption[0].WrappedKey,
		rsd.Encryption[0].KeyFingerprint,
		rsd.Encryption[0].Salt,
	} {
		binary.BigEndian.PutUint64(length[:], uint64(len(field)))
		digest.Write(length[:])
		digest.Write([]byte(field))
	}

	return fmt.Sprintf("sha256:%x", digest.Sum(nil))
}

func verifyRSDSpec(rsd *velerov1api.StorageDescriptor, expectedFormat velerov1api.StorageFormat) error {
	if velerov1api.StorageFormat(rsd.FormatVersion) != expectedFormat {
		return errors.Errorf("RSD format version %q does not match expected version %q", rsd.FormatVersion, expectedFormat)
	}

	if len(rsd.Encryption) != 1 {
		return errors.Errorf("RSD encryption envelope count (%d) is not expected", len(rsd.Encryption))
	}

	checksum := headerChecksum(rsd)
	if checksum != rsd.HeaderChecksum {
		return errors.New("RSD header checksum mismatch")
	}

	return nil
}

func verifyRSD(rsd *velerov1api.StorageDescriptor, passphrase string, expectedFormat velerov1api.StorageFormat) error {
	if err := verifyRSDSpec(rsd, expectedFormat); err != nil {
		return err
	}

	envelope := encryption.EncryptionEnvelope{
		WrappedKey:     rsd.Encryption[0].WrappedKey,
		KeyFingerprint: rsd.Encryption[0].KeyFingerprint,
		Salt:           rsd.Encryption[0].Salt,
	}

	return encryption.VerifyBMKEnvelope(envelope, passphrase, encryption.CreateBMKAAD(rsd.BSLID))
}

func extractBMKFromRSD(rsd *velerov1api.StorageDescriptor, passphrase string, expectedFormat velerov1api.StorageFormat) ([]byte, error) {
	if err := verifyRSDSpec(rsd, expectedFormat); err != nil {
		return nil, err
	}

	envelope := encryption.EncryptionEnvelope{
		WrappedKey:     rsd.Encryption[0].WrappedKey,
		KeyFingerprint: rsd.Encryption[0].KeyFingerprint,
		Salt:           rsd.Encryption[0].Salt,
	}

	return encryption.ExtractBMKFromEnvelope(envelope, passphrase, encryption.CreateBMKAAD(rsd.BSLID))
}
