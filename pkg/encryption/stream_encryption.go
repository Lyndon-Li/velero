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
	"context"
	"io"
)

type StreamEncryption interface {
	Encrypt(ctx context.Context, target io.Writer, source io.Reader) error
	Decrypt(ctx context.Context, target io.Writer, source io.Reader) error
}

func NewStreamEncryptor(string, string) (StreamEncryption, error) {
	return nil, nil
}

func NewStreamDecryptor(string, string, io.Reader) (StreamEncryption, error) {
	return nil, nil
}
