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
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/velero-io/velero/pkg/encryption"
	"github.com/velero-io/velero/pkg/plugin/velero"
	velerotest "github.com/velero-io/velero/pkg/test"
)

type testStreamEncryption struct {
	decrypt        func(io.Writer, io.Reader) error
	decryptContext func(context.Context, io.Writer, io.Reader) error
	encrypt        func(context.Context, io.Writer, io.Reader) error
}

func (e testStreamEncryption) Encrypt(ctx context.Context, w io.Writer, r io.Reader) error {
	if e.encrypt != nil {
		return e.encrypt(ctx, w, r)
	}
	_, err := io.Copy(w, r)
	return err
}
func (e testStreamEncryption) Decrypt(ctx context.Context, w io.Writer, r io.Reader) error {
	if e.decryptContext != nil {
		return e.decryptContext(ctx, w, r)
	}
	return e.decrypt(w, r)
}

type encryptedTestBackend struct {
	velero.ObjectStore
	source io.ReadCloser
	err    error
	put    func(string, string, io.Reader) error
}

func (b encryptedTestBackend) GetObject(string, string) (io.ReadCloser, error) {
	return b.source, b.err
}

type trackedEncryptedSource struct {
	io.ReadCloser
	closes   atomic.Int32
	closeErr error
}

func (s *trackedEncryptedSource) Close() error {
	s.closes.Add(1)
	return errors.Join(s.ReadCloser.Close(), s.closeErr)
}

func TestEncryptedObjectStoreGetObject(t *testing.T) {
	decryptErr := errors.New("authentication failed")
	closeErr := errors.New("close failed")
	for _, tt := range []struct {
		name                 string
		decryptErr, closeErr error
	}{
		{name: "success"},
		{name: "decryption failure", decryptErr: decryptErr},
		{name: "source close failure", closeErr: closeErr},
		{name: "both failures", decryptErr: decryptErr, closeErr: closeErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := &trackedEncryptedSource{ReadCloser: io.NopCloser(strings.NewReader("ciphertext")), closeErr: tt.closeErr}
			cipher := testStreamEncryption{decrypt: func(w io.Writer, r io.Reader) error {
				data, err := io.ReadAll(r)
				if err != nil {
					return err
				}
				if string(data) != "ciphertext" {
					return errors.New("unexpected ciphertext")
				}
				if tt.decryptErr != nil {
					return tt.decryptErr
				}
				_, err = io.WriteString(w, "plaintext")
				return err
			}}
			store := newTestEncryptedObjectStore(encryptedTestBackend{source: source}, cipher)
			reader, err := store.GetObject("bucket", "key")
			require.NoError(t, err)
			data, err := io.ReadAll(reader)
			if tt.decryptErr != nil {
				require.ErrorIs(t, err, tt.decryptErr)
			}
			if tt.closeErr != nil {
				require.NotErrorIs(t, err, tt.closeErr)
			}
			if tt.decryptErr == nil {
				require.NoError(t, err)
			}
			if tt.decryptErr == nil {
				require.Equal(t, "plaintext", string(data))
			}
			// Read excludes backend cleanup errors, but explicit Close currently
			// returns them, including on repeated calls.
			for range 2 {
				err = reader.Close()
				if tt.closeErr != nil {
					require.ErrorIs(t, err, tt.closeErr)
				} else {
					require.NoError(t, err)
				}
			}
			require.EqualValues(t, 1, source.closes.Load())
		})
	}
}

func TestEncryptedObjectStoreGetObjectBackendError(t *testing.T) {
	expected := errors.New("get failed")
	store := newEncryptedObjectStore(encryptedTestBackend{err: expected}, NewBackupStoreLayoutV2(""), velerotest.NewLogger())
	reader, err := store.GetObject("bucket", "key")
	require.ErrorIs(t, err, expected)
	require.Nil(t, reader)
}

func TestEncryptedObjectStoreGetObjectEarlyClose(t *testing.T) {
	for _, blockedOn := range []string{"source read", "plaintext write"} {
		t.Run(blockedOn, func(t *testing.T) {
			sourceReader, sourceWriter := io.Pipe()
			defer sourceWriter.Close()
			source := &trackedEncryptedSource{ReadCloser: sourceReader, closeErr: errors.New("close failed")}
			started := make(chan struct{})
			done := make(chan error, 1)
			cipher := testStreamEncryption{decrypt: func(w io.Writer, r io.Reader) error {
				close(started)
				var err error
				if blockedOn == "source read" {
					_, err = r.Read(make([]byte, 1))
				} else {
					_, err = io.WriteString(w, "plaintext")
				}
				done <- err
				return err
			}}
			store := newTestEncryptedObjectStore(encryptedTestBackend{source: source}, cipher)
			reader, err := store.GetObject("bucket", "key")
			require.NoError(t, err)
			defer reader.Close()
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("decryptor did not start")
			}
			var wg sync.WaitGroup
			closeResults := make(chan error, 8)
			for range 8 {
				wg.Go(func() { closeResults <- reader.Close() })
			}
			wg.Wait()
			close(closeResults)
			for err := range closeResults {
				require.ErrorIs(t, err, source.closeErr)
			}
			select {
			case err := <-done:
				require.ErrorIs(t, err, io.ErrClosedPipe)
			case <-time.After(5 * time.Second):
				t.Fatal("decryptor did not exit after Close")
			}
			require.EqualValues(t, 1, source.closes.Load())
		})
	}
}

func TestEncryptedObjectStoreGetObjectReadError(t *testing.T) {
	sourceReader, sourceWriter := io.Pipe()
	expected := errors.New("download failed")
	require.NoError(t, sourceWriter.CloseWithError(expected))
	source := &trackedEncryptedSource{ReadCloser: sourceReader}
	cipher := testStreamEncryption{decrypt: func(w io.Writer, r io.Reader) error { _, err := io.Copy(w, r); return err }}
	store := newTestEncryptedObjectStore(encryptedTestBackend{source: source}, cipher)
	reader, err := store.GetObject("bucket", "key")
	require.NoError(t, err)
	defer reader.Close()
	_, err = io.ReadAll(reader)
	require.ErrorIs(t, err, expected)
	require.NoError(t, reader.Close())
	require.EqualValues(t, 1, source.closes.Load())
}

// Each test operation receives its own cipher; the production store retains only
// the factory, not shared encryption state.
func newTestEncryptedObjectStore(backend velero.ObjectStore, cipher encryption.StreamEncryption) *encryptedObjectStore {
	store := newEncryptedObjectStore(backend, NewBackupStoreLayoutV2(""), velerotest.NewLogger())
	store.newDecryptor = func(string, string, io.Reader) (encryption.StreamEncryption, error) { return cipher, nil }
	return store
}

func (b encryptedTestBackend) PutObject(bucket, key string, body io.Reader) error {
	return b.put(bucket, key, body)
}

func TestEncryptedObjectStoreInitializationErrors(t *testing.T) {
	initErr := errors.New("initialization failed")
	closeErr := errors.New("close failed")
	source := &trackedEncryptedSource{ReadCloser: io.NopCloser(strings.NewReader("ciphertext")), closeErr: closeErr}
	store := newEncryptedObjectStore(encryptedTestBackend{source: source, put: func(string, string, io.Reader) error {
		t.Error("backend upload should not start after initialization failure")
		return nil
	}}, NewBackupStoreLayoutV2(""), velerotest.NewLogger())
	store.newEncryptor = func(string, string) (encryption.StreamEncryption, error) { return nil, initErr }
	store.newDecryptor = func(string, string, io.Reader) (encryption.StreamEncryption, error) { return nil, initErr }
	err := store.PutObject("bucket", "key", strings.NewReader("plaintext"))
	require.ErrorIs(t, err, initErr)
	reader, err := store.GetObject("bucket", "key")
	require.Nil(t, reader)
	require.ErrorIs(t, err, initErr)
	require.NotErrorIs(t, err, closeErr)
	require.EqualValues(t, 1, source.closes.Load())
}

func TestEncryptedObjectStorePerOperationInitialization(t *testing.T) {
	var uploads []string
	backend := encryptedTestBackend{put: func(bucket, key string, r io.Reader) error {
		require.Equal(t, "bucket", bucket)
		require.Equal(t, "key", key)
		data, err := io.ReadAll(r)
		uploads = append(uploads, string(data))
		return err
	}}
	store := newEncryptedObjectStore(backend, NewBackupStoreLayoutV2(""), velerotest.NewLogger())
	encryptCalls := 0
	store.newEncryptor = func(bucket, key string) (encryption.StreamEncryption, error) {
		require.Equal(t, "bucket", bucket)
		require.Equal(t, "key", key)
		encryptCalls++
		used := false
		return testStreamEncryption{encrypt: func(ctx context.Context, w io.Writer, r io.Reader) error {
			if ctx == nil {
				return errors.New("missing encryption context")
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if used {
				return errors.New("encryption instance reused")
			}
			used = true
			_, err := io.Copy(w, r)
			return err
		}}, nil
	}
	decryptCalls := 0
	store.newDecryptor = func(bucket, key string, source io.Reader) (encryption.StreamEncryption, error) {
		require.Equal(t, "bucket", bucket)
		require.Equal(t, "key", key)
		decryptCalls++
		header := make([]byte, len("header:"))
		if _, err := io.ReadFull(source, header); err != nil {
			return nil, err
		}
		require.Equal(t, "header:", string(header))
		used := false
		return testStreamEncryption{decrypt: func(w io.Writer, r io.Reader) error {
			if used {
				return errors.New("decryption instance reused")
			}
			used = true
			_, err := io.Copy(w, r)
			return err
		}}, nil
	}
	for range 2 {
		require.NoError(t, store.PutObject("bucket", "key", strings.NewReader("plaintext")))
		source := &trackedEncryptedSource{ReadCloser: io.NopCloser(strings.NewReader("header:plaintext"))}
		backend.source = source
		store.backend = backend
		reader, err := store.GetObject("bucket", "key")
		require.NoError(t, err)
		// The producer is blocked writing plaintext until the caller starts reading.
		require.EqualValues(t, 0, source.closes.Load())
		data, err := io.ReadAll(reader)
		require.NoError(t, err)
		require.Equal(t, "plaintext", string(data))
		require.NoError(t, reader.Close())
		require.EqualValues(t, 1, source.closes.Load())
	}
	require.Equal(t, 2, encryptCalls)
	require.Equal(t, 2, decryptCalls)
	require.Equal(t, []string{"plaintext", "plaintext"}, uploads)
}

func TestEncryptedObjectStorePutObjectEncryptionError(t *testing.T) {
	expected := errors.New("encryption failed")
	store := newEncryptedObjectStore(encryptedTestBackend{put: func(_, _ string, r io.Reader) error {
		_, err := io.Copy(io.Discard, r)
		return err
	}}, NewBackupStoreLayoutV2(""), velerotest.NewLogger())
	store.newEncryptor = func(string, string) (encryption.StreamEncryption, error) {
		return testStreamEncryption{encrypt: func(context.Context, io.Writer, io.Reader) error { return expected }}, nil
	}
	require.ErrorIs(t, store.PutObject("bucket", "key", strings.NewReader("plaintext")), expected)
}

func TestEncryptedObjectStorePutObjectBackendFailure(t *testing.T) {
	expected := errors.New("upload failed")
	started := make(chan struct{})
	done := make(chan error, 1)
	store := newEncryptedObjectStore(encryptedTestBackend{put: func(_, _ string, _ io.Reader) error {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Error("encryption did not start")
		}
		return expected
	}}, NewBackupStoreLayoutV2(""), velerotest.NewLogger())
	store.newEncryptor = func(string, string) (encryption.StreamEncryption, error) {
		return testStreamEncryption{encrypt: func(ctx context.Context, w io.Writer, r io.Reader) error {
			close(started)
			_, err := io.Copy(w, r)
			done <- err
			return err
		}}, nil
	}
	require.ErrorIs(t, store.PutObject("bucket", "key", strings.NewReader("plaintext")), expected)
	select {
	case err := <-done:
		require.ErrorIs(t, err, io.ErrClosedPipe)
	case <-time.After(5 * time.Second):
		t.Fatal("encryption did not stop after upload failure")
	}
}

func TestEncryptedObjectStoreCloseWaitsForDecryption(t *testing.T) {
	source := &trackedEncryptedSource{ReadCloser: io.NopCloser(strings.NewReader("ciphertext"))}
	writeStopped := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseDecryptor := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseDecryptor()
	cipher := testStreamEncryption{decrypt: func(w io.Writer, _ io.Reader) error {
		_, err := io.WriteString(w, "plaintext")
		close(writeStopped)
		// Simulate cleanup after the pipe write has been interrupted.
		<-release
		return err
	}}
	store := newTestEncryptedObjectStore(encryptedTestBackend{source: source}, cipher)
	reader, err := store.GetObject("bucket", "key")
	require.NoError(t, err)
	closed := make(chan error, 1)
	go func() { closed <- reader.Close() }()
	select {
	case <-writeStopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not interrupt the pipe write")
	}
	select {
	case <-closed:
		t.Fatal("Close returned while decryption was still running")
	case <-time.After(50 * time.Millisecond):
	}
	releaseDecryptor()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return after decryption finished")
	}
	require.EqualValues(t, 1, source.closes.Load())
	require.NoError(t, reader.Close())
}

func TestEncryptedObjectStoreCloseCancelsThenWaits(t *testing.T) {
	source := &trackedEncryptedSource{ReadCloser: io.NopCloser(strings.NewReader("ciphertext"))}
	cancelled := make(chan struct{})
	releaseCleanup := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(releaseCleanup) }) }
	defer release()
	cipher := testStreamEncryption{decryptContext: func(ctx context.Context, _ io.Writer, _ io.Reader) error {
		// No pipe I/O: only explicit cancellation can stop this work.
		<-ctx.Done()
		close(cancelled)
		<-releaseCleanup
		return ctx.Err()
	}}
	store := newTestEncryptedObjectStore(encryptedTestBackend{source: source}, cipher)
	reader, err := store.GetObject("bucket", "key")
	require.NoError(t, err)
	closed := make(chan error, 1)
	go func() { closed <- reader.Close() }()
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not cancel decryption")
	}
	select {
	case <-closed:
		t.Fatal("Close returned before cancelled decryption cleaned up")
	case <-time.After(50 * time.Millisecond):
	}
	release()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not join cancelled decryption")
	}
	require.EqualValues(t, 1, source.closes.Load())
	require.NoError(t, reader.Close())
}

func TestEncryptedObjectStoreObjectEncryption(t *testing.T) {
	for _, prefix := range []string{"", "tenant/"} {
		layout := NewBackupStoreLayoutV2(prefix)
		for _, tt := range []struct {
			name, key string
			encrypted bool
		}{
			{"backup public", layout.getBackupPubliKey("backup"), false},
			{"restore public", layout.getRestorePubliKey("restore"), false},
			{"backup metadata", layout.getBackupMetadataKey("backup"), true},
			{"backup contents", layout.getBackupContentsKey("backup"), true},
			{"descriptor", layout.getRootDescriptorKey(), true},
			{"backup log", layout.getBackupLogKey("backup"), true},
			{"restore log", layout.getRestoreLogKey("restore"), true},
			{"restore resource list", layout.getRestoreResourceListKey("restore"), true},
			{"unknown object", prefix + "unknown", true},
		} {
			t.Run(prefix+tt.name, func(t *testing.T) {
				store := newEncryptedObjectStore(newInMemoryObjectStore("bucket"), layout, velerotest.NewLogger())
				require.Equal(t, tt.encrypted, store.isObjectEncrypted(tt.key))
				expected := errors.New("crypto initialization reached")
				store.newEncryptor = func(bucket, key string) (encryption.StreamEncryption, error) {
					require.Equal(t, "bucket", bucket)
					require.Equal(t, tt.key, key)
					return nil, expected
				}
				store.newDecryptor = func(bucket, key string, _ io.Reader) (encryption.StreamEncryption, error) {
					require.Equal(t, "bucket", bucket)
					require.Equal(t, tt.key, key)
					return nil, expected
				}
				const payload = `{"name":"example"}`
				err := store.PutObject("bucket", tt.key, strings.NewReader(payload))
				if tt.encrypted {
					require.ErrorIs(t, err, expected)
					// Seed backend data to reach decryption initialization independently.
					require.NoError(t, store.backend.PutObject("bucket", tt.key, strings.NewReader(payload)))
				} else {
					require.NoError(t, err)
				}
				reader, err := store.GetObject("bucket", tt.key)
				if tt.encrypted {
					require.ErrorIs(t, err, expected)
					require.Nil(t, reader)
				} else {
					require.NoError(t, err)
					defer reader.Close()
					data, err := io.ReadAll(reader)
					require.NoError(t, err)
					require.Equal(t, payload, string(data))
				}
			})
		}
	}
}

func TestEncryptedObjectStorePublicDataDelegation(t *testing.T) {
	layout := NewBackupStoreLayoutV2("tenant")
	key := layout.getBackupPubliKey("backup")
	expected := errors.New("backend failure")
	body := strings.NewReader("public data")
	source := &trackedEncryptedSource{ReadCloser: io.NopCloser(strings.NewReader("public data")), closeErr: expected}
	backend := encryptedTestBackend{source: source, put: func(bucket, gotKey string, gotBody io.Reader) error {
		require.Equal(t, "bucket", bucket)
		require.Equal(t, key, gotKey)
		require.Same(t, body, gotBody)
		return expected
	}}
	store := newEncryptedObjectStore(backend, layout, velerotest.NewLogger())
	// A public object must never require crypto initialization.
	store.newEncryptor = nil
	store.newDecryptor = nil
	require.ErrorIs(t, store.PutObject("bucket", key, body), expected)
	reader, err := store.GetObject("bucket", key)
	require.NoError(t, err)
	require.Same(t, source, reader)
	require.Zero(t, source.closes.Load())
	require.ErrorIs(t, reader.Close(), expected)
	require.EqualValues(t, 1, source.closes.Load())
	backend.err = expected
	store.backend = backend
	reader, err = store.GetObject("bucket", key)
	require.Nil(t, reader)
	require.ErrorIs(t, err, expected)
}
