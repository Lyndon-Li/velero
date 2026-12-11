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
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const testBMKBSLID = "example-bsl"

func TestCreateBMKEnvelope(t *testing.T) {
	const passphrase = "test backup passphrase"
	aad := CreateBMKAAD(testBMKBSLID)
	envelope, err := CreateBMKEnvelope(passphrase, aad)
	require.NoError(t, err)

	salt, err := base64.StdEncoding.DecodeString(envelope.Salt)
	require.NoError(t, err)
	require.Len(t, salt, 16)
	wrapped, err := base64.StdEncoding.DecodeString(envelope.WrappedKey)
	require.NoError(t, err)
	require.Len(t, wrapped, 12+32+16)

	kek, err := pbkdf2.Key(sha256.New, passphrase, salt, 600_000, 32)
	require.NoError(t, err)
	block, err := aes.NewCipher(kek)
	require.NoError(t, err)
	aead, err := cipher.NewGCMWithRandomNonce(block)
	require.NoError(t, err)
	contextHash := sha256.Sum256(append([]byte("velero-bmk-envelope-v1"), aad...))
	unwrapped, err := aead.Open(nil, nil, wrapped, contextHash[:])
	require.NoError(t, err)
	require.Len(t, unwrapped, 32)
	require.Equal(t, fmt.Sprintf("sha256:%x", sha256.Sum256(unwrapped)), envelope.KeyFingerprint)

	wrongPrefixHash := sha256.Sum256(append([]byte("velero-bmk-envelope-v2"), aad...))
	_, err = aead.Open(nil, nil, wrapped, wrongPrefixHash[:])
	require.Error(t, err)

	another, err := CreateBMKEnvelope(passphrase, aad)
	require.NoError(t, err)
	require.NotEqual(t, envelope.KeyFingerprint, another.KeyFingerprint)
}

func TestWrapBMKEnvelopePreservesBMK(t *testing.T) {
	const oldPassphrase = "test backup passphrase"
	const newPassphrase = "rotated backup passphrase"
	aad := CreateBMKAAD(testBMKBSLID)
	envelope, err := CreateBMKEnvelope(oldPassphrase, aad)
	require.NoError(t, err)
	bmk, err := ExtractBMKFromEnvelope(*envelope, oldPassphrase, aad)
	require.NoError(t, err)

	rewrapped, err := WrapBMKEnvelope(bmk, newPassphrase, aad)
	require.NoError(t, err)
	require.NotEqual(t, envelope.Salt, rewrapped.Salt)
	require.NotEqual(t, envelope.WrappedKey, rewrapped.WrappedKey)
	require.Equal(t, envelope.KeyFingerprint, rewrapped.KeyFingerprint)
	extracted, err := ExtractBMKFromEnvelope(*rewrapped, newPassphrase, aad)
	require.NoError(t, err)
	require.Equal(t, bmk, extracted)
	require.NoError(t, VerifyBMKEnvelope(*rewrapped, newPassphrase, aad))
	require.ErrorContains(t, VerifyBMKEnvelope(*rewrapped, oldPassphrase, aad), "error unwrapping BMK")
}

func TestCreateBMKEnvelopeRejectsInvalidInput(t *testing.T) {
	envelope, err := CreateBMKEnvelope("", CreateBMKAAD(testBMKBSLID))
	require.ErrorContains(t, err, "passphrase is empty")
	require.Nil(t, envelope)
}

func TestWrapBMKEnvelopeRejectsInvalidBMK(t *testing.T) {
	envelope, err := WrapBMKEnvelope([]byte("short"), "test backup passphrase", CreateBMKAAD(testBMKBSLID))
	require.ErrorContains(t, err, "invalid BMK length")
	require.Nil(t, envelope)
}

func TestExtractBMKFromEnvelopeRejectsInvalidInput(t *testing.T) {
	const passphrase = "test backup passphrase"
	aad := CreateBMKAAD(testBMKBSLID)
	envelope, err := CreateBMKEnvelope(passphrase, aad)
	require.NoError(t, err)
	bmk, err := ExtractBMKFromEnvelope(*envelope, "", aad)
	require.ErrorContains(t, err, "passphrase is empty")
	require.Nil(t, bmk)
	bmk, err = ExtractBMKFromEnvelope(*envelope, "wrong passphrase", aad)
	require.ErrorContains(t, err, "error unwrapping BMK")
	require.Nil(t, bmk)
	bmk, err = ExtractBMKFromEnvelope(*envelope, passphrase, CreateBMKAAD("different-bsl"))
	require.ErrorContains(t, err, "error unwrapping BMK")
	require.Nil(t, bmk)

	wrapped, err := base64.StdEncoding.DecodeString(envelope.WrappedKey)
	require.NoError(t, err)
	wrapped[len(wrapped)-1] ^= 1
	tamperedKey := base64.StdEncoding.EncodeToString(wrapped)

	for _, tc := range []struct {
		name    string
		modify  func(*EncryptionEnvelope)
		wantErr string
	}{
		{"invalid salt encoding", func(e *EncryptionEnvelope) { e.Salt = "!" }, "error decoding BMK envelope salt"},
		{"short salt", func(e *EncryptionEnvelope) { e.Salt = "AA==" }, "invalid BMK envelope salt length"},
		{"invalid wrapped key encoding", func(e *EncryptionEnvelope) { e.WrappedKey = "!" }, "error decoding BMK wrapped key"},
		{"short wrapped key", func(e *EncryptionEnvelope) { e.WrappedKey = "AA==" }, "invalid BMK wrapped key length"},
		{"tampered wrapped key", func(e *EncryptionEnvelope) { e.WrappedKey = tamperedKey }, "error unwrapping BMK"},
		{"wrong fingerprint", func(e *EncryptionEnvelope) { e.KeyFingerprint = "sha256:" + strings.Repeat("0", 64) }, "BMK fingerprint mismatch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			modified := *envelope
			tc.modify(&modified)
			bmk, err := ExtractBMKFromEnvelope(modified, passphrase, aad)
			require.ErrorContains(t, err, tc.wantErr)
			require.Nil(t, bmk)
		})
	}
}
