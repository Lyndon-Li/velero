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

package encryption

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
)

const (
	bmkSaltSize          = 16
	bmkKEKLength         = 32
	bmkPBKDF2Iterations  = 600000
	bmkEnvelopeAADPrefix = "velero-bmk-envelope-v1"
	gcmNonceLength       = 12
	authTagLength        = 16
	bmkWrappedKeyLength  = gcmNonceLength + bmkLength + authTagLength
)

type EncryptionEnvelope struct {
	WrappedKey     string
	KeyFingerprint string
	Salt           string
}

func CreateBMKEnvelope(passphrase string, aad []byte) (*EncryptionEnvelope, error) {
	var bmk [bmkLength]byte
	if _, err := rand.Read(bmk[:]); err != nil {
		return nil, fmt.Errorf("error generating BMK: %v", err)
	}

	return WrapBMKEnvelope(bmk[:], passphrase, aad)
}

func WrapBMKEnvelope(bmk []byte, passphrase string, aad []byte) (*EncryptionEnvelope, error) {
	if len(bmk) != bmkLength {
		return nil, fmt.Errorf("invalid BMK length %d, expected %d bytes", len(bmk), bmkLength)
	}

	if passphrase == "" {
		return nil, errors.New("BMK envelope passphrase is empty")
	}

	var salt [bmkSaltSize]byte
	if _, err := rand.Read(salt[:]); err != nil {
		return nil, fmt.Errorf("error generating BMK envelope salt: %v", err)
	}

	kek, err := pbkdf2.Key(sha256.New, passphrase, salt[:], bmkPBKDF2Iterations, bmkKEKLength)
	if err != nil {
		return nil, fmt.Errorf("error deriving BMK wrapping key: %v", err)
	}

	block, err := aes.NewCipher(kek)
	if err != nil {
		return nil, fmt.Errorf("error initializing BMK wrapping cipher: %v", err)
	}

	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, fmt.Errorf("error initializing BMK wrapping GCM: %v", err)
	}

	binding := sha256.New()
	binding.Write([]byte(bmkEnvelopeAADPrefix))
	binding.Write(aad)
	contextHash := binding.Sum(nil)

	wrapped := aead.Seal(nil, nil, bmk, contextHash)
	fingerprint := sha256.Sum256(bmk)

	return &EncryptionEnvelope{
		WrappedKey:     base64.StdEncoding.EncodeToString(wrapped),
		KeyFingerprint: "sha256:" + hex.EncodeToString(fingerprint[:]),
		Salt:           base64.StdEncoding.EncodeToString(salt[:]),
	}, nil
}

func VerifyBMKEnvelope(envelope EncryptionEnvelope, passphrase string, aad []byte) error {
	_, err := ExtractBMKFromEnvelope(envelope, passphrase, aad)
	return err
}

func ExtractBMKFromEnvelope(envelope EncryptionEnvelope, passphrase string, aad []byte) ([]byte, error) {
	if passphrase == "" {
		return nil, errors.New("BMK envelope passphrase is empty")
	}

	salt, err := base64.StdEncoding.DecodeString(envelope.Salt)
	if err != nil {
		return nil, fmt.Errorf("error decoding BMK envelope salt: %v", err)
	}

	if len(salt) != bmkSaltSize {
		return nil, fmt.Errorf("invalid BMK envelope salt length %d, expected %d bytes", len(salt), bmkSaltSize)
	}

	wrapped, err := base64.StdEncoding.DecodeString(envelope.WrappedKey)
	if err != nil {
		return nil, fmt.Errorf("error decoding BMK wrapped key: %v", err)
	}

	if len(wrapped) != bmkWrappedKeyLength {
		return nil, fmt.Errorf("invalid BMK wrapped key length %d, expected %d bytes", len(wrapped), bmkWrappedKeyLength)
	}

	kek, err := pbkdf2.Key(sha256.New, passphrase, salt, bmkPBKDF2Iterations, bmkKEKLength)
	if err != nil {
		return nil, fmt.Errorf("error deriving BMK wrapping key: %v", err)
	}

	block, err := aes.NewCipher(kek)
	if err != nil {
		return nil, fmt.Errorf("error initializing BMK wrapping cipher: %v", err)
	}

	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, fmt.Errorf("error initializing BMK wrapping GCM: %v", err)
	}

	binding := sha256.New()
	binding.Write([]byte(bmkEnvelopeAADPrefix))
	binding.Write(aad)
	contextHash := binding.Sum(nil)

	bmk, err := aead.Open(nil, nil, wrapped, contextHash)
	if err != nil {
		return nil, fmt.Errorf("error unwrapping BMK: %v", err)
	}

	fingerprint := sha256.Sum256(bmk)
	if envelope.KeyFingerprint != "sha256:"+hex.EncodeToString(fingerprint[:]) {
		return nil, errors.New("BMK fingerprint mismatch")
	}

	return bmk, nil
}
