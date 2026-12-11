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
	"crypto/sha256"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCreateFileEncryptionAADPreservesFieldBoundaries(t *testing.T) {
	aad := CreateFileEncryptionAAD("ab", "c")
	require.Equal(t, aad, CreateFileEncryptionAAD("ab", "c"))
	require.NotEqual(t, aad, CreateFileEncryptionAAD("a", "bc"))
	require.NotEqual(t, aad, CreateFileEncryptionAAD("b", "c"))
}

func TestCreateBMKAAD(t *testing.T) {
	expected := sha256.Sum256([]byte("\x00\x00\x00\x00\x00\x00\x00\x0bexample-bsl"))
	aad := CreateBMKAAD("example-bsl")
	require.Equal(t, expected[:], aad)
	require.NotEqual(t, aad, CreateBMKAAD("different-bsl"))
}
