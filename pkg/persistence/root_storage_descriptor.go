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
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"

	"github.com/cockroachdb/errors"
	"github.com/google/uuid"
	velerov1api "github.com/velero-io/velero/pkg/apis/velero/v1"
	"github.com/velero-io/velero/pkg/encryption"
)

const (
	BackupStoreCompression = "zstd"
)

type SecretGetter interface {
	GetSecretValue(string, string, string) (string, error)
}

func CreateRSDForBSL(location *velerov1api.BackupStorageLocation, secretGetter SecretGetter) (*velerov1api.StorageDescriptor, error) {
	if location.Spec.StorageFormat != velerov1api.BackupStorageFormat20 {
		return nil, errors.Errorf("RSD is not support by backup storage format %s", location.Spec.StorageFormat)
	}

	if location.Spec.Encryption == nil {
		return nil, errors.New("encryption configurations are empty")
	}

	if location.Spec.Encryption.SecretName == "" {
		return nil, errors.New("encryption secret name is empty")
	}

	passphrase, err := secretGetter.GetSecretValue(location.Namespace, location.Spec.Encryption.SecretName, location.Name)
	if err != nil {
		return nil, errors.Wrapf(err, "error getting passphrase from secret %s", location.Spec.Encryption.SecretName)
	}

	rsd := &velerov1api.StorageDescriptor{
		FormatVersion:           string(location.Spec.StorageFormat),
		AuxiliaryDataEncryption: location.Spec.Encryption.AuxiliaryDataEncryptionConfig,
		Compression:             BackupStoreCompression,
		BSLID:                   uuid.NewString(),
	}

	envelope, err := encryption.CreateBMKEnvelope(passphrase, encryption.CreateBMKAAD(rsd.BSLID))
	if err != nil {
		return nil, errors.Wrap(err, "error creating bmk envelope")
	}

	rsd.Encryption.KeyFingerprint = envelope.KeyFingerprint
	rsd.Encryption.Salt = envelope.Salt
	rsd.Encryption.WrappedKey = envelope.WrappedKey

	rsd.HeaderChecksum = headerChecksum(rsd)

	return rsd, nil
}

func VerifyRSDByBSL(location *velerov1api.BackupStorageLocation, secretGetter SecretGetter) error {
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

	passphrase, err := secretGetter.GetSecretValue(location.Namespace, location.Spec.Encryption.SecretName, location.Name)
	if err != nil {
		return errors.Wrapf(err, "error getting passphrase from secret %s", location.Spec.Encryption.SecretName)
	}

	return verifyRSD(location.Status.StorageDescriptor, passphrase, location.Spec.StorageFormat)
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

func headerChecksum(rsd *velerov1api.StorageDescriptor) string {
	digest := sha256.New()

	var length [8]byte
	for _, field := range []string{
		rsd.FormatVersion,
		rsd.BSLID,
		rsd.Encryption.WrappedKey,
		rsd.Encryption.KeyFingerprint,
		rsd.Encryption.Salt,
		rsd.Compression,
	} {
		binary.BigEndian.PutUint64(length[:], uint64(len(field)))
		digest.Write(length[:])
		digest.Write([]byte(field))
	}

	for _, enabled := range []bool{
		rsd.AuxiliaryDataEncryption.EncryptResourceList,
		rsd.AuxiliaryDataEncryption.EncryptLogs,
	} {
		var flag [1]byte
		if enabled {
			flag[0] = 1
		}

		digest.Write(flag[:])
	}

	return fmt.Sprintf("sha256:%x", digest.Sum(nil))
}

func verifyRSD(rsd *velerov1api.StorageDescriptor, passphrase string, expectedFormat velerov1api.StorageFormat) error {
	if velerov1api.StorageFormat(rsd.FormatVersion) != expectedFormat {
		return errors.Errorf("RSD format version %q does not match expected version %q", rsd.FormatVersion, expectedFormat)
	}

	checksum := headerChecksum(rsd)
	if checksum != rsd.HeaderChecksum {
		return errors.New("RSD header checksum mismatch")
	}

	envelope := encryption.EncryptionEnvelope{
		WrappedKey:     rsd.Encryption.WrappedKey,
		KeyFingerprint: rsd.Encryption.KeyFingerprint,
		Salt:           rsd.Encryption.Salt,
	}

	return encryption.VerifyBMKEnvelope(envelope, passphrase, encryption.CreateBMKAAD(rsd.BSLID))
}
