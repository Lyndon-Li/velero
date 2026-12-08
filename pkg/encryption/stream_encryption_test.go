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
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"
)

func testEncryptionContext() EncryptionContext {
	return EncryptionContext{Key: bytes.Repeat([]byte{0x42}, 32), AAD: []byte("encoded-bsl-backup-file")}
}

// Independent format decoder for tests: does not use production framing helpers
// or the unfinished Decrypt method.
func decodeTestStream(data []byte, ec EncryptionContext) ([]byte, error) {
	const headerSize = 48
	if len(data) < headerSize || string(data[:8]) != "VELEROE1" {
		return nil, errors.New("invalid header")
	}
	header := data[:headerSize]
	if binary.BigEndian.Uint32(header[44:48]) != 65536 {
		return nil, errors.New("invalid chunk size")
	}
	binding := sha256.New()
	binding.Write(header)
	var length [8]byte
	binary.BigEndian.PutUint64(length[:], uint64(len(ec.AAD)))
	binding.Write(length[:])
	binding.Write(ec.AAD)
	digest := binding.Sum(nil)
	key, err := hkdf.Key(sha256.New, ec.Key, header[8:40], "velero-stream-v1/key\x00"+string(digest), 32)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	data = data[headerSize:]
	var output []byte
	for index := uint64(0); ; index++ {
		if len(data) < 5 {
			return nil, errors.New("missing final frame")
		}
		frame := data[:5]
		size := int(binary.BigEndian.Uint32(frame[:4]))
		final := frame[4]
		if size > 65536 || final > 1 || (final == 0 && size != 65536) || (final == 1 && size == 65536) {
			return nil, errors.New("invalid frame")
		}
		end := 5 + size + aead.Overhead()
		if len(data) < end {
			return nil, io.ErrUnexpectedEOF
		}
		nonce := make([]byte, 12)
		copy(nonce, header[40:44])
		binary.BigEndian.PutUint64(nonce[4:], index)
		aad := append([]byte(nil), digest...)
		aad = binary.BigEndian.AppendUint64(aad, index)
		aad = append(aad, frame...)
		plaintext, err := aead.Open(nil, nonce, data[5:end], aad)
		if err != nil {
			return nil, err
		}
		output = append(output, plaintext...)
		data = data[end:]
		if final == 1 {
			if len(data) != 0 {
				return nil, errors.New("trailing ciphertext")
			}
			return output, nil
		}
	}
}

func TestStreamEncryptionEncrypt(t *testing.T) {
	for _, size := range []int{0, 1, 65535, 65536, 65537, 2 * 65536, 3*65536 + 123} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			ec := testEncryptionContext()
			encryptor := &streamEncryption{encryptionContext: ec}
			plaintext := bytes.Repeat([]byte("a"), size)
			var output bytes.Buffer
			require.NoError(t, encryptor.Encrypt(context.Background(), &output, bytes.NewReader(plaintext)))
			// One final short frame follows all full frames, including an empty final.
			require.Equal(t, 48+size+(size/65536+1)*(5+16), output.Len())
			decoded, err := decodeTestStream(output.Bytes(), ec)
			require.NoError(t, err)
			require.Equal(t, string(plaintext), string(decoded))
		})
	}
}

func TestStreamEncryptionFreshParameters(t *testing.T) {
	ec := testEncryptionContext()
	encryptor := &streamEncryption{encryptionContext: ec}
	var first, second bytes.Buffer
	require.NoError(t, encryptor.Encrypt(context.Background(), &first, bytes.NewBufferString("same plaintext")))
	require.NoError(t, encryptor.Encrypt(context.Background(), &second, bytes.NewBufferString("same plaintext")))
	require.NotEqual(t, first.Bytes()[8:40], second.Bytes()[8:40])
	require.NotEqual(t, first.Bytes(), second.Bytes())
	for _, data := range [][]byte{first.Bytes(), second.Bytes()} {
		plaintext, err := decodeTestStream(data, ec)
		require.NoError(t, err)
		require.Equal(t, "same plaintext", string(plaintext))
	}
}

func TestStreamEncryptionAuthentication(t *testing.T) {
	ec := testEncryptionContext()
	var output bytes.Buffer
	require.NoError(t, (&streamEncryption{encryptionContext: ec}).Encrypt(context.Background(), &output, bytes.NewReader(bytes.Repeat([]byte{7}, 2*65536))))
	original := output.Bytes()
	for _, offset := range []int{0, 8, 40, 44, 48, 52, 53, len(original) - 1} {
		t.Run(fmt.Sprintf("tampered byte %d", offset), func(t *testing.T) {
			changed := bytes.Clone(original)
			changed[offset] ^= 1
			_, err := decodeTestStream(changed, ec)
			require.Error(t, err)
		})
	}
	for _, size := range []int{0, 47, 48, len(original) - 1, len(original) - 21} {
		_, err := decodeTestStream(original[:size], ec)
		require.Error(t, err)
	}
	frameSize := 5 + 65536 + 16
	swapped := bytes.Clone(original)
	copy(swapped[48:48+frameSize], original[48+frameSize:48+2*frameSize])
	copy(swapped[48+frameSize:48+2*frameSize], original[48:48+frameSize])
	_, err := decodeTestStream(swapped, ec)
	require.Error(t, err)
	_, err = decodeTestStream(append(bytes.Clone(original), 0), ec)
	require.Error(t, err)
	wrongKey := testEncryptionContext()
	wrongKey.Key[0] ^= 1
	_, err = decodeTestStream(original, wrongKey)
	require.Error(t, err)
	wrongAAD := testEncryptionContext()
	wrongAAD.AAD = []byte("another-object")
	_, err = decodeTestStream(original, wrongAAD)
	require.Error(t, err)
}

type streamTestReader func([]byte) (int, error)

func (f streamTestReader) Read(p []byte) (int, error) { return f(p) }

type streamTestWriter func([]byte) (int, error)

func (f streamTestWriter) Write(p []byte) (int, error) { return f(p) }

func TestStreamEncryptionIOErrors(t *testing.T) {
	encryptor := &streamEncryption{encryptionContext: testEncryptionContext()}
	expected := errors.New("I/O failure")
	for _, readErr := range []error{expected, io.ErrUnexpectedEOF} {
		for _, size := range []int{0, 1, 65536} {
			var output bytes.Buffer
			err := encryptor.Encrypt(context.Background(), &output, streamTestReader(func(p []byte) (int, error) { return size, readErr }))
			require.EqualError(t, err, "error reading plaintext chunk 0: "+readErr.Error())
			require.Equal(t, 48, output.Len(), "no authenticated EOF on source failure")
		}
	}
	for _, failAt := range []int{1, 2, 3} {
		calls := 0
		err := encryptor.Encrypt(context.Background(), streamTestWriter(func(p []byte) (int, error) {
			calls++
			if calls == failAt {
				return 0, expected
			}
			return len(p), nil
		}), bytes.NewReader(make([]byte, 65536)))
		if failAt == 1 {
			require.EqualError(t, err, "error writing stream header: "+expected.Error())
		} else {
			require.EqualError(t, err, fmt.Sprintf("error writting ciphertext chunk %d: %v", failAt-2, expected))
		}
	}
	err := encryptor.Encrypt(context.Background(), streamTestWriter(func(p []byte) (int, error) { return len(p) - 1, nil }), bytes.NewReader(nil))
	require.EqualError(t, err, "error writing stream header: "+io.ErrShortWrite.Error())
	err = encryptor.Encrypt(context.Background(), io.Discard, streamTestReader(func([]byte) (int, error) { return 0, nil }))
	require.EqualError(t, err, "error reading plaintext chunk 0: "+io.ErrNoProgress.Error())
}

func TestStreamEncryptionShortReads(t *testing.T) {
	for _, wrap := range []func(io.Reader) io.Reader{iotest.OneByteReader, iotest.HalfReader, iotest.DataErrReader} {
		ec := testEncryptionContext()
		var output bytes.Buffer
		plaintext := bytes.Repeat([]byte{3}, 65537)
		err := (&streamEncryption{encryptionContext: ec}).Encrypt(context.Background(), &output, wrap(bytes.NewReader(plaintext)))
		require.NoError(t, err)
		decoded, err := decodeTestStream(output.Bytes(), ec)
		require.NoError(t, err)
		require.Equal(t, plaintext, decoded)
	}
}

func TestStreamEncryptionCancellation(t *testing.T) {
	encryptor := &streamEncryption{encryptionContext: testEncryptionContext()}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var output bytes.Buffer
	require.ErrorIs(t, encryptor.Encrypt(ctx, &output, bytes.NewReader(nil)), context.Canceled)
	require.Zero(t, output.Len())
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	err := encryptor.Encrypt(ctx, &output, streamTestReader(func(p []byte) (int, error) {
		p[0] = 1
		cancel()
		return 1, nil
	}))
	require.EqualError(t, err, "error reading plaintext chunk 0: "+context.Canceled.Error())
	require.Equal(t, 48, output.Len())
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	err = encryptor.Encrypt(ctx, streamTestWriter(func(p []byte) (int, error) {
		calls++
		cancel()
		return len(p), nil
	}), bytes.NewReader(nil))
	require.EqualError(t, err, "error writing stream header: "+context.Canceled.Error())
	require.Equal(t, 1, calls)
}

func TestStreamEncryptionInvalidContext(t *testing.T) {
	for _, ec := range []EncryptionContext{{}, {Key: make([]byte, 16), AAD: []byte("aad")}, {Key: make([]byte, 32)}} {
		var output bytes.Buffer
		require.Error(t, (&streamEncryption{encryptionContext: ec}).Encrypt(context.Background(), &output, bytes.NewReader(nil)))
		require.Zero(t, output.Len())
	}
}

func TestStreamEncryptionFullChunkWithEOF(t *testing.T) {
	ec := testEncryptionContext()
	calls := 0
	source := streamTestReader(func(p []byte) (int, error) {
		calls++
		if calls > 1 {
			return 0, errors.New("read after EOF")
		}
		for i := range p {
			p[i] = 7
		}
		return len(p), io.EOF
	})
	var output bytes.Buffer
	require.NoError(t, (&streamEncryption{encryptionContext: ec}).Encrypt(context.Background(), &output, source))
	require.Equal(t, 1, calls)
	plaintext, err := decodeTestStream(output.Bytes(), ec)
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat([]byte{7}, 65536), plaintext)
}

func TestStreamChunkReaderFinalChunk(t *testing.T) {
	for _, size := range []int{0, 3, 4} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			calls := 0
			chunks := streamChunkReader{source: streamTestReader(func(p []byte) (int, error) {
				calls++
				if calls > 1 {
					return 0, errors.New("read after EOF")
				}
				return copy(p, bytes.Repeat([]byte{7}, size)), io.EOF
			})}
			buf := make([]byte, 4)
			n, err := chunks.readStreamChunk(context.Background(), buf)
			require.Equal(t, size, n)
			if size == len(buf) {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, io.EOF)
			}
			n, err = chunks.readStreamChunk(context.Background(), buf)
			require.Zero(t, n)
			require.ErrorIs(t, err, io.EOF)
			require.Equal(t, 1, calls)

			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			_, err = chunks.readStreamChunk(ctx, buf)
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, 1, calls)
		})
	}
}
