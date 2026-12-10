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
	"crypto/hkdf"
	"crypto/sha256"
	"fmt"
)

const (
	dekDescription = "velero-dek-v1/key"
	bmkLength      = 32
)

func CreateDekResource(bmk []byte, bslID string, backupName string) ([]byte, error) {
	return createDEK(bmk, bslID, "resource", backupName)
}

func CreateDekRepo(bmk []byte, bslID string, repoID string) ([]byte, error) {
	return createDEK(bmk, bslID, "repository", repoID)
}

func createDEK(bmk []byte, bslID string, purpose string, id string) ([]byte, error) {
	if len(bmk) != bmkLength {
		return nil, fmt.Errorf("invalid BMK length %d, expected %d bytes", len(bmk), bmkLength)
	}

	contextHash := sha256.Sum256([]byte(purpose + id))
	return hkdf.Key(sha256.New, bmk, []byte(bslID), dekDescription+"\x00"+string(contextHash[:]), hkdfKeyLength)
}
