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

package v1

type StorageDescriptor struct {
	FormatVersion           string                  `json:"formatVersion"`
	BSLID                   string                  `json:"bslID"`
	HeaderChecksum          string                  `json:"headerChecksum"`
	Encryption              EncryptionEnvelope      `json:"encryption"`
	AuxiliaryDataEncryption AuxiliaryDataEncryption `json:"auxiliaryDataEncryption"`
	Compression             string                  `json:"compression"`
}

type EncryptionEnvelope struct {
	WrappedKey     string `json:"wrappedKey"`
	KeyFingerprint string `json:"keyFingerprint"`
	Salt           string `json:"salt"`
}

type AuxiliaryDataEncryption struct {
	// +optional
	EncryptResourceList bool `json:"encryptResourceList"`
	// +optional
	EncryptLogs bool `json:"encryptLogs"`
}
