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
	"io"

	velerov1api "github.com/velero-io/velero/pkg/apis/velero/v1"
)

type Compressor interface {
	NewReader(src io.Reader) (io.ReadCloser, error)
	NewWriter(dest io.Writer) (io.WriteCloser, error)
}

type compressor struct {
	newReader func(io.Reader) (io.ReadCloser, error)
	newWriter func(io.Writer) (io.WriteCloser, error)
}

func NewCompressor(storageFormat velerov1api.StorageFormat) Compressor {
	if storageFormat == velerov1api.BackupStorageFormat10 {
		return &compressor{newReader: newGzipReader, newWriter: newGzipWriter}
	}

	return &compressor{newReader: newZstdReader, newWriter: newZstdWriter}
}

func (c *compressor) NewReader(src io.Reader) (io.ReadCloser, error) {
	return c.newReader(src)
}

func (c *compressor) NewWriter(dest io.Writer) (io.WriteCloser, error) {
	return c.newWriter(dest)
}
