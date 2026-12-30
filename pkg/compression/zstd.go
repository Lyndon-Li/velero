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

	"github.com/klauspost/compress/zstd"
)

const (
	decodeConcurrency = int(1)
	windowSize        = int(4 << 20)
)

func newZstdReader(src io.Reader) (io.ReadCloser, error) {
	decoder, err := zstd.NewReader(src, zstd.WithDecoderConcurrency(decodeConcurrency))
	if err != nil {
		return nil, err
	}

	return decoder.IOReadCloser(), nil
}

func newZstdWriter(dest io.Writer) (io.WriteCloser, error) {
	return zstd.NewWriter(dest,
		zstd.WithEncoderLevel(zstd.SpeedDefault),
		zstd.WithWindowSize(windowSize),
		zstd.WithEncoderConcurrency(decodeConcurrency),
	)
}
