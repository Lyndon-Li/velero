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
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"unsafe"
)

type StreamEncryption interface {
	Encrypt(ctx context.Context, target io.Writer, source io.Reader) error
	Decrypt(ctx context.Context, target io.Writer, source io.Reader) error
}

type EncryptionContext struct {
	Key []byte
	AAD []byte
}

type streamEncryption struct {
	encryptionContext EncryptionContext
}

const (
	streamMagic                  = "VELEROE1"
	streamChunkSize       uint32 = 64 * 1024
	streamSaltSize               = 32
	streamNoncePrefixSize        = 4
	streamHeaderSize             = len(streamMagic) + streamSaltSize + streamNoncePrefixSize + int(unsafe.Sizeof(streamChunkSize))
	streamFrameHeaderSize        = 5
	streamChunkIndexSize         = 8
	maxStreamChunks       uint64 = 1 << 32
	encryptionKeyLength          = 32
	hkdfKeyLength                = 32
	hkdfKeyDescription           = "velero-stream-v1/key"
)

func NewStreamEncryptor(string, string) (StreamEncryption, error) {
	return &streamEncryption{}, nil
}

func NewStreamDecryptor(string, string, io.Reader) (StreamEncryption, error) {
	return &streamEncryption{}, nil
}

// header: magic (8) | random salt (32) | nonce prefix (4) | chunk size (uint32)
// frame:  plaintext length (uint32) | final flag (1) | GCM ciphertext + authentication tag
// nonces: nonce prefix (4) | chunk index (uint64)
func (s *streamEncryption) Encrypt(ctx context.Context, target io.Writer, source io.Reader) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if len(s.encryptionContext.Key) != encryptionKeyLength {
		return fmt.Errorf("invalid encryption key length %d", len(s.encryptionContext.Key))
	}

	if len(s.encryptionContext.AAD) == 0 {
		return errors.New("AAD is empty")
	}

	saltStart := len(streamMagic)
	nonceStart := saltStart + streamSaltSize

	header := make([]byte, streamHeaderSize)

	copy(header, streamMagic)

	if _, err := rand.Read(header[saltStart : nonceStart+streamNoncePrefixSize]); err != nil {
		return fmt.Errorf("error generating nonce prefix: %w", err)
	}

	binary.BigEndian.PutUint32(header[len(header)-int(unsafe.Sizeof(streamChunkSize)):], streamChunkSize)

	var aadLength [8]byte
	binary.BigEndian.PutUint64(aadLength[:], uint64(len(s.encryptionContext.AAD)))

	binding := sha256.New()
	binding.Write(header)
	binding.Write(aadLength[:])
	binding.Write(s.encryptionContext.AAD)
	contextHash := binding.Sum(nil)

	key, err := hkdf.Key(sha256.New, s.encryptionContext.Key, header[saltStart:nonceStart], hkdfKeyDescription+"\x00"+string(contextHash), hkdfKeyLength)
	if err != nil {
		return fmt.Errorf("error deriving stream key: %v", err)
	}
	defer clear(key)

	if err := writeStreamBytes(ctx, target, header); err != nil {
		return fmt.Errorf("error writing stream header: %v", err)
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		return fmt.Errorf("error initializing stream cipher: %v", err)
	}

	aead, err := cipher.NewGCM(block)
	if err != nil {
		return fmt.Errorf("error initializing stream AEAD: %v", err)
	}

	plaintext := make([]byte, streamChunkSize)
	defer clear(plaintext)

	frame := make([]byte, streamFrameHeaderSize, streamFrameHeaderSize+int(streamChunkSize)+aead.Overhead())

	nonce := make([]byte, aead.NonceSize())
	copy(nonce, header[nonceStart:nonceStart+streamNoncePrefixSize])

	chunkAAD := make([]byte, len(contextHash)+streamChunkIndexSize+streamFrameHeaderSize)
	copy(chunkAAD, contextHash)

	chunks := streamChunkReader{source: source}
	for index := uint64(0); index < maxStreamChunks; index++ {
		n, readErr := chunks.readStreamChunk(ctx, plaintext)

		if readErr != nil && readErr != io.EOF {
			return fmt.Errorf("error reading plaintext chunk %d: %v", index, readErr)
		}

		if err := ctx.Err(); err != nil {
			return err
		}

		final := readErr == io.EOF

		frame = frame[:streamFrameHeaderSize]
		binary.BigEndian.PutUint32(frame[:4], uint32(n))
		frame[4] = 0
		if readErr == io.EOF {
			frame[4] = 1
		}

		binary.BigEndian.PutUint64(nonce[streamNoncePrefixSize:], index)
		binary.BigEndian.PutUint64(chunkAAD[len(contextHash):], index)
		copy(chunkAAD[len(contextHash)+streamChunkIndexSize:], frame)
		frame = aead.Seal(frame, nonce, plaintext[:n], chunkAAD)

		if err := writeStreamBytes(ctx, target, frame); err != nil {
			return fmt.Errorf("error writting ciphertext chunk %d: %v", index, err)
		}

		if final {
			return nil
		}
	}

	return errors.New("source exceeds chunk limit")
}

type streamChunkReader struct {
	source io.Reader
	eof    bool
}

func (r *streamChunkReader) readStreamChunk(ctx context.Context, buf []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	if r.eof {
		return 0, io.EOF
	}

	total := 0
	for total < len(buf) {
		if err := ctx.Err(); err != nil {
			return total, err
		}

		n, err := r.source.Read(buf[total:])

		if err != nil && err != io.EOF {
			return total, err
		}

		if n < 0 || n > len(buf)-total {
			return total, errors.New("invalid plaintext read count")
		}

		total += n

		if err == io.EOF {
			r.eof = true

			if total == len(buf) {
				return total, nil
			}

			return total, io.EOF
		}

		if total == len(buf) {
			return total, nil
		}
	}

	return total, nil
}

func writeStreamBytes(ctx context.Context, target io.Writer, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	n, err := target.Write(data)
	if err != nil {
		return err
	}

	if n != len(data) {
		return io.ErrShortWrite
	}

	return ctx.Err()
}

func (s *streamEncryption) Decrypt(ctx context.Context, target io.Writer, source io.Reader) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if len(s.encryptionContext.Key) != encryptionKeyLength {
		return fmt.Errorf("invalid encryption key length %d", len(s.encryptionContext.Key))
	}

	if len(s.encryptionContext.AAD) == 0 {
		return errors.New("AAD is empty")
	}

	input := streamCiphertextReader{source: source}
	header := make([]byte, streamHeaderSize)
	if _, err := input.readFull(ctx, header); err != nil {
		return fmt.Errorf("error reading stream header: %v", err)
	}

	if string(header[:len(streamMagic)]) != streamMagic {
		return errors.New("invalid stream magic")
	}

	if binary.BigEndian.Uint32(header[len(header)-int(unsafe.Sizeof(streamChunkSize)):]) != streamChunkSize {
		return errors.New("invalid stream chunk size")
	}

	saltStart := len(streamMagic)
	nonceStart := saltStart + streamSaltSize

	var aadLength [8]byte
	binary.BigEndian.PutUint64(aadLength[:], uint64(len(s.encryptionContext.AAD)))
	binding := sha256.New()
	binding.Write(header)
	binding.Write(aadLength[:])
	binding.Write(s.encryptionContext.AAD)
	contextHash := binding.Sum(nil)

	key, err := hkdf.Key(sha256.New, s.encryptionContext.Key, header[saltStart:nonceStart], hkdfKeyDescription+"\x00"+string(contextHash), hkdfKeyLength)
	if err != nil {
		return fmt.Errorf("error deriving stream key: %v", err)
	}
	defer clear(key)

	block, err := aes.NewCipher(key)
	if err != nil {
		return fmt.Errorf("error initializing stream cipher: %v", err)
	}

	aead, err := cipher.NewGCM(block)
	if err != nil {
		return fmt.Errorf("error initializing stream AEAD: %v", err)
	}

	frame := make([]byte, streamFrameHeaderSize)

	ciphertext := make([]byte, int(streamChunkSize)+aead.Overhead())

	plaintext := make([]byte, 0, streamChunkSize)
	defer clear(plaintext[:cap(plaintext)])

	nonce := make([]byte, aead.NonceSize())
	copy(nonce, header[nonceStart:nonceStart+streamNoncePrefixSize])

	chunkAAD := make([]byte, len(contextHash)+streamChunkIndexSize+streamFrameHeaderSize)
	copy(chunkAAD, contextHash)

	for index := uint64(0); index < maxStreamChunks; index++ {
		if _, err := input.readFull(ctx, frame); err != nil {
			return fmt.Errorf("error reading ciphertext frame %d: %v", index, err)
		}

		if frame[4] > 1 {
			return fmt.Errorf("invalid final flag %d", frame[4])
		}
		final := frame[4] == 1

		size := binary.BigEndian.Uint32(frame[:4])

		if size > streamChunkSize || (!final && size != streamChunkSize) || (final && size == streamChunkSize) {
			return fmt.Errorf("invalid ciphertext frame chunk %d, size %d, final %v", index, size, final)
		}

		sealed := ciphertext[:int(size)+aead.Overhead()]
		if _, err := input.readFull(ctx, sealed); err != nil {
			return fmt.Errorf("error reading ciphertext chunk %d: %v", index, err)
		}

		if err := ctx.Err(); err != nil {
			return err
		}

		binary.BigEndian.PutUint64(nonce[streamNoncePrefixSize:], index)
		binary.BigEndian.PutUint64(chunkAAD[len(contextHash):], index)
		copy(chunkAAD[len(contextHash)+streamChunkIndexSize:], frame)
		plaintext, err = aead.Open(plaintext[:0], nonce, sealed, chunkAAD)
		if err != nil {
			return fmt.Errorf("error authenticating ciphertext chunk %d: %v", index, err)
		}

		if final {
			var extra [1]byte
			if _, err := input.readFull(ctx, extra[:]); err != io.EOF {
				if err != nil {
					return fmt.Errorf("error checking ciphertext EOF: %v", err)
				}

				return errors.New("trailing data after final ciphertext frame is not expected")
			}
		}

		if err := writeStreamBytes(ctx, target, plaintext); err != nil {
			return fmt.Errorf("error writing plaintext chunk %d: %v", index, err)
		}

		if final {
			return nil
		}
	}

	return errors.New("source exceeds chunk limit")
}

type streamCiphertextReader struct {
	source io.Reader
	eof    bool
}

func (r *streamCiphertextReader) readFull(ctx context.Context, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		if err := ctx.Err(); err != nil {
			return total, err
		}

		if r.eof {
			return total, io.EOF
		}

		n, err := r.source.Read(buf[total:])

		if err != nil && err != io.EOF {
			return total, err
		}

		if n < 0 || n > len(buf)-total {
			return total, errors.New("invalid ciphertext read count")
		}

		total += n

		if err == io.EOF {
			r.eof = true
		}
	}

	return total, ctx.Err()
}
