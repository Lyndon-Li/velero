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
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	velerov1api "github.com/velero-io/velero/pkg/apis/velero/v1"
	providermocks "github.com/velero-io/velero/pkg/plugin/velero/mocks"
)

func TestBackupStoreJSONArtifacts(t *testing.T) {
	descriptor := velerov1api.StorageDescriptor{
		FormatVersion:  string(velerov1api.BackupStorageFormat20),
		BSLID:          "example-bsl",
		Compression:    "zstd",
		HeaderChecksum: "example-checksum",
		Encryption: velerov1api.EncryptionEnvelope{
			WrappedKey:     "example-wrapped-key",
			KeyFingerprint: "example-fingerprint",
			Salt:           "example-salt",
		},
		AuxiliaryDataEncryption: velerov1api.AuxiliaryDataEncryption{EncryptLogs: true},
	}
	const descriptorJSON = `{
		"formatVersion": "` + string(velerov1api.BackupStorageFormat20) + `",
		"bslID": "example-bsl",
		"compression": "zstd",
		"headerChecksum": "example-checksum",
		"encryption": {"wrappedKey": "example-wrapped-key", "keyFingerprint": "example-fingerprint", "salt": "example-salt"},
		"auxiliaryDataEncryption": {"encryptResourceList": false, "encryptLogs": true}
	}`
	tests := []struct {
		name, suffix string
		put          func(*backupStore) error
		get          func(*backupStore) (any, error)
		wantJSON     string
		wantResult   any
	}{
		{"descriptor", "velero-storage.json",
			func(s *backupStore) error { return s.PutStorageDescriptor(descriptor) },
			func(s *backupStore) (any, error) { return s.GetStorageDescriptor() },
			descriptorJSON, &descriptor},
		{"backup public data", "backups/example/example-public.json",
			func(s *backupStore) error {
				reader := strings.NewReader("{}")
				_, _ = reader.Seek(0, io.SeekEnd)
				return s.PutBackupPublicData("example", reader)
			},
			func(s *backupStore) (any, error) { return s.GetBackupPublicData("example") },
			"{}", &PublicBackupInfo{}},
		{"restore public data", "restores/example/restore-example-public.json",
			func(s *backupStore) error {
				reader := strings.NewReader("{}")
				_, _ = reader.Seek(0, io.SeekEnd)
				return s.PutRestorePublicData("example", reader)
			},
			func(s *backupStore) (any, error) { return s.GetRestorePublicData("example") },
			"{}", &PublicRestoreInfo{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, prefix := range []string{"", "tenant/"} {
				t.Run("round trip/"+prefix, func(t *testing.T) {
					h := newBackupStoreTestHarness("bucket", prefix)
					h.layout = NewBackupStoreLayoutV2(prefix)
					require.NoError(t, tt.put(h.backupStore))
					assert.JSONEq(t, tt.wantJSON, string(h.objectStore.Data["bucket"][prefix+"v2/"+tt.suffix]))
					result, err := tt.get(h.backupStore)
					require.NoError(t, err)
					assert.Equal(t, tt.wantResult, result)
				})
			}
			t.Run("unsupported layout", func(t *testing.T) {
				for _, version := range []velerov1api.StorageFormat{velerov1api.BackupStorageFormat10, "unknown"} {
					h := newBackupStoreTestHarness("bucket", "")
					h.layout = newBackupStoreLayoutWithVersion("", version)
					require.Error(t, tt.put(h.backupStore))
					result, err := tt.get(h.backupStore)
					require.Error(t, err)
					assert.Nil(t, result)
					assert.Empty(t, h.objectStore.Data["bucket"])
				}
			})
			t.Run("missing object", func(t *testing.T) {
				h := newBackupStoreTestHarness("bucket", "")
				h.layout = NewBackupStoreLayoutV2("")
				result, err := tt.get(h.backupStore)
				require.Error(t, err)
				assert.Nil(t, result)
			})
			t.Run("invalid JSON", func(t *testing.T) {
				for _, data := range []string{"", "{", "null", "[]", "{} garbage", "{} {}"} {
					h := newBackupStoreTestHarness("bucket", "")
					h.layout = NewBackupStoreLayoutV2("")
					h.objectStore.Data["bucket"]["v2/"+tt.suffix] = []byte(data)
					result, err := tt.get(h.backupStore)
					require.Error(t, err, "data: %q", data)
					assert.Nil(t, result)
				}
			})
			t.Run("storage errors", func(t *testing.T) {
				expected := errors.New("storage unavailable")
				store := new(providermocks.ObjectStore)
				s := &backupStore{objectStore: store, bucket: "bucket", layout: NewBackupStoreLayoutV2("")}
				store.On("GetObject", "bucket", "v2/"+tt.suffix).Return(nil, expected).Once()
				result, err := tt.get(s)
				require.ErrorIs(t, err, expected)
				assert.Nil(t, result)
				store.AssertExpectations(t)
				h := newBackupStoreTestHarness("bucket", "")
				h.layout = NewBackupStoreLayoutV2("")
				delete(h.objectStore.Data, "bucket")
				require.Error(t, tt.put(h.backupStore))
			})
			t.Run("reader error closes object", func(t *testing.T) {
				expected := errors.New("read failed")
				reader := &jsonArtifactErrorReader{err: expected}
				store := new(providermocks.ObjectStore)
				s := &backupStore{objectStore: store, bucket: "bucket", layout: NewBackupStoreLayoutV2("")}
				store.On("GetObject", "bucket", "v2/"+tt.suffix).Return(reader, nil).Once()
				result, err := tt.get(s)
				require.ErrorIs(t, err, expected)
				assert.Nil(t, result)
				assert.True(t, reader.closed)
				store.AssertExpectations(t)
			})
		})
	}
}

type jsonArtifactErrorReader struct {
	err    error
	closed bool
}

func (r *jsonArtifactErrorReader) Read([]byte) (int, error) { return 0, r.err }
func (r *jsonArtifactErrorReader) Close() error             { r.closed = true; return nil }
