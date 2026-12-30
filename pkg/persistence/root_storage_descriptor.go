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
	"fmt"
	"strconv"

	"github.com/cockroachdb/errors"
	"github.com/google/uuid"
	"github.com/velero-io/velero/pkg/encryption"
)

type StorageDescriptor struct {
	FormatVersion  string               `json:"formatVersion"`
	BSLID          string               `json:"bslID"`
	ActiveID       string               `json:"activeID"`
	Encryption     []EncryptionEnvelope `json:"encryption"`
	HeaderChecksum string               `json:"headerChecksum"`
}

type EncryptionEnvelope struct {
	ID             string `json:"id"`
	WrappedKey     string `json:"wrappedKey"`
	KeyFingerprint string `json:"keyFingerprint"`
	Salt           string `json:"salt"`
}

func CreateRSD(storageFormat string, passphrase string) (*StorageDescriptor, error) {
	rsd := &StorageDescriptor{
		FormatVersion: storageFormat,
		BSLID:         uuid.NewString(),
	}

	envelope, err := encryption.CreateBMKEnvelope(passphrase, encryption.CreateBMKAAD(rsd.BSLID))
	if err != nil {
		return nil, errors.Wrap(err, "error creating bmk envelope")
	}

	keyID := strconv.FormatUint(uint64(1), 10)

	encryption := EncryptionEnvelope{
		ID:             keyID,
		Salt:           envelope.Salt,
		WrappedKey:     envelope.WrappedKey,
		KeyFingerprint: envelope.KeyFingerprint,
	}

	rsd.ActiveID = keyID
	rsd.Encryption = []EncryptionEnvelope{encryption}
	rsd.HeaderChecksum = headerChecksum(rsd)

	return rsd, nil
}

func CreateDEKResourceForRSD(rsd *StorageDescriptor, passphrase string, storageFormat string) ([]byte, error) {
	bmk, err := extractBMKFromRSD(rsd, passphrase, storageFormat)
	if err != nil {
		return nil, errors.Wrap(err, "error extracting bmk")
	}
	defer clear(bmk)

	return encryption.CreateDekResource(bmk, rsd.BSLID)
}

func CreateDEKRepo(rsd *StorageDescriptor, passphrase string, storageFormat string, repoKey string) ([]byte, error) {
	bmk, err := extractBMKFromRSD(rsd, passphrase, storageFormat)
	if err != nil {
		return nil, errors.Wrap(err, "error extracting bmk")
	}
	defer clear(bmk)

	return encryption.CreateDekRepo(bmk, rsd.BSLID, repoKey)
}

func headerChecksum(rsd *StorageDescriptor) string {
	digest := sha256.New()

	var length [8]byte
	for _, field := range []string{
		rsd.FormatVersion,
		rsd.BSLID,
		rsd.ActiveID,
	} {
		binary.BigEndian.PutUint64(length[:], uint64(len(field)))
		digest.Write(length[:])
		digest.Write([]byte(field))
	}

	for _, e := range rsd.Encryption {
		for _, field := range []string{
			e.ID,
			e.KeyFingerprint,
			e.Salt,
			e.WrappedKey,
		} {
			binary.BigEndian.PutUint64(length[:], uint64(len(field)))
			digest.Write(length[:])
			digest.Write([]byte(field))
		}
	}

	return fmt.Sprintf("sha256:%x", digest.Sum(nil))
}

func verifyRSDSpec(rsd *StorageDescriptor, expectedFormat string) error {
	if rsd.FormatVersion != expectedFormat {
		return errors.Errorf("RSD format version %q does not match expected version %q", rsd.FormatVersion, expectedFormat)
	}

	if len(rsd.Encryption) != 1 {
		return errors.Errorf("RSD encryption envelope count (%d) is not expected", len(rsd.Encryption))
	}

	checksum := headerChecksum(rsd)
	if checksum != rsd.HeaderChecksum {
		return errors.New("RSD header checksum mismatch")
	}

	if getActiveEnvelope(rsd) == nil {
		return fmt.Errorf("no matching active envelope, ID %s", rsd.ActiveID)
	}

	return nil
}

func VerifyRSD(rsd *StorageDescriptor, passphrase string, expectedFormat string) error {
	if err := verifyRSDSpec(rsd, expectedFormat); err != nil {
		return err
	}

	return encryption.VerifyBMKEnvelope(*getActiveEnvelope(rsd), passphrase, encryption.CreateBMKAAD(rsd.BSLID))
}

func extractBMKFromRSD(rsd *StorageDescriptor, passphrase string, expectedFormat string) ([]byte, error) {
	if err := verifyRSDSpec(rsd, expectedFormat); err != nil {
		return nil, err
	}

	return encryption.ExtractBMKFromEnvelope(*getActiveEnvelope(rsd), passphrase, encryption.CreateBMKAAD(rsd.BSLID))
}

func getActiveEnvelope(rsd *StorageDescriptor) *encryption.EncryptionEnvelope {
	var envelope *encryption.EncryptionEnvelope
	for _, e := range rsd.Encryption {
		if rsd.ActiveID == e.ID {
			envelope = &encryption.EncryptionEnvelope{
				KeyFingerprint: e.KeyFingerprint,
				WrappedKey:     e.WrappedKey,
				Salt:           e.Salt,
			}

			break
		}
	}

	return envelope
}
