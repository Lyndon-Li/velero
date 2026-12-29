/*
Copyright The Velero Contributors.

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

package compression

import (
	"fmt"
	"io"

	velerov1api "github.com/velero-io/velero/pkg/apis/velero/v1"
)

type Factory interface {
	NewReader(src io.Reader) (io.ReadCloser, error)
	NewWriter(dest io.Writer) (io.WriteCloser, error)
}

type factory struct {
	newReader func(io.Reader) (io.ReadCloser, error)
	newWriter func(io.Writer) (io.WriteCloser, error)
}

func NewFactory(storageFormat velerov1api.StorageFormat) (Factory, error) {
	switch storageFormat {
	case velerov1api.BackupStorageFormat10:
		return &factory{newReader: newGzipReader, newWriter: newGzipWriter}, nil
	case velerov1api.BackupStorageFormat20:
		return &factory{newReader: newZSTDReader, newWriter: newZSTDWriter}, nil
	default:
		return nil, fmt.Errorf("unsupported backup storage format %q", storageFormat)
	}
}

func (f *factory) NewReader(src io.Reader) (io.ReadCloser, error) {
	return f.newReader(src)
}

func (f *factory) NewWriter(dest io.Writer) (io.WriteCloser, error) {
	return f.newWriter(dest)
}
