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
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCreateDekRejectsInvalidBMK(t *testing.T) {
	for _, bmk := range [][]byte{nil, make([]byte, 31), make([]byte, 33)} {
		key, err := CreateDekResource(bmk, "bsl", "backup")
		require.ErrorContains(t, err, "invalid BMK length")
		require.Nil(t, key)

		key, err = CreateDekRepo(bmk, "bsl", "repo")
		require.ErrorContains(t, err, "invalid BMK length")
		require.Nil(t, key)
	}
}

func TestCreateDekSeparatesPurposes(t *testing.T) {
	bmk := bytes.Repeat([]byte{0x42}, 32)
	resource, err := CreateDekResource(bmk, "bsl", "name")
	require.NoError(t, err)
	require.Len(t, resource, 32)

	repo, err := CreateDekRepo(bmk, "bsl", "name")
	require.NoError(t, err)
	require.Len(t, repo, 32)
	require.NotEqual(t, resource, repo)
}
