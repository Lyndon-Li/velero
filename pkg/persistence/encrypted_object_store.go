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
	"io"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"

	"github.com/velero-io/velero/pkg/encryption"
	"github.com/velero-io/velero/pkg/plugin/velero"
)

type encryptedObjectStore struct {
	config     map[string]string
	backend    velero.ObjectStore
	layout     *BackupStoreLayout
	passphrase string
	logger     logrus.FieldLogger

	newEncryption func(encryption.EncryptionContext) (encryption.StreamEncryption, error)
}

func newEncryptedObjectStore(backend velero.ObjectStore, layout *BackupStoreLayout, passphrase string, logger logrus.FieldLogger) *encryptedObjectStore {
	o := &encryptedObjectStore{
		backend:       backend,
		layout:        layout,
		logger:        logger,
		passphrase:    passphrase,
		newEncryption: encryption.NewStreamEncryption,
	}

	return o
}

func (o *encryptedObjectStore) Init(config map[string]string) error {
	return o.backend.Init(config)
}

func (o *encryptedObjectStore) PutObject(bucket, key string, body io.Reader) error {
	if !o.isObjectEncrypted(key) {
		return o.backend.PutObject(bucket, key, body)
	}

	encryption, err := o.newEncryption(encryption.EncryptionContext{
		Key: []byte(o.passphrase),
		AAD: encryption.CreateFileEncryptionAAD(o.layout.getShortKey(key)),
	})
	if err != nil {
		return errors.Wrapf(err, "error initializing encryption for object %s", key)
	}

	reader, writer := io.Pipe()
	defer reader.Close()

	go func() {
		err := encryption.Encrypt(context.Background(), writer, body)
		if err != nil {
			o.logger.WithError(err).Errorf("Failed to encrypt object %s", key)
		}

		writer.CloseWithError(err)
	}()

	return o.backend.PutObject(bucket, key, reader)
}

func (o *encryptedObjectStore) ObjectExists(bucket, key string) (bool, error) {
	return o.backend.ObjectExists(bucket, key)
}

func (o *encryptedObjectStore) GetObject(bucket, key string) (io.ReadCloser, error) {
	obj, err := o.backend.GetObject(bucket, key)
	if err != nil {
		return nil, errors.Wrapf(err, "error getting object %s", key)
	}

	if !o.isObjectEncrypted(key) {
		return obj, nil
	}

	obj = &closeOnceReadCloser{ReadCloser: obj}
	encryption, err := o.newEncryption(encryption.EncryptionContext{
		Key: []byte(o.passphrase),
		AAD: encryption.CreateFileEncryptionAAD(o.layout.getShortKey(key)),
	})
	if err != nil {
		if err := obj.Close(); err != nil {
			o.logger.WithError(err).Warnf("Failed to close backend reader for object %s", key)
		}

		return nil, errors.Wrapf(err, "error initializing decryption for object %s", key)
	}

	ctx, cancel := context.WithCancel(context.Background())
	reader, writer := io.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer cancel()
		err := encryption.Decrypt(ctx, writer, obj)
		if err != nil {
			o.logger.WithError(err).Errorf("Failed to decrypt object %s", key)
		}

		writer.CloseWithError(err)

		if err := obj.Close(); err != nil {
			o.logger.WithError(err).Warnf("Failed to close backend reader for object %s", key)
		}
	}()

	return &decryptionReader{PipeReader: reader, objCloser: obj, done: done, cancel: cancel}, nil
}

type closeOnceReadCloser struct {
	io.ReadCloser
	once     sync.Once
	closeErr error
}

func (r *closeOnceReadCloser) Close() error {
	r.once.Do(func() { r.closeErr = r.ReadCloser.Close() })
	return r.closeErr
}

type decryptionReader struct {
	*io.PipeReader
	objCloser io.Closer
	done      <-chan struct{}
	cancel    context.CancelFunc
}

func (r *decryptionReader) Close() error {
	r.cancel()
	pipeErr := r.PipeReader.Close()
	objErr := r.objCloser.Close()
	<-r.done

	return errors.Join(pipeErr, objErr)
}

func (o *encryptedObjectStore) ListCommonPrefixes(bucket, prefix, delimiter string) ([]string, error) {
	return o.backend.ListCommonPrefixes(bucket, prefix, delimiter)
}

func (o *encryptedObjectStore) ListObjects(bucket, prefix string) ([]string, error) {
	return o.backend.ListObjects(bucket, prefix)
}

func (o *encryptedObjectStore) DeleteObject(bucket, key string) error {
	return o.backend.DeleteObject(bucket, key)
}

func (o *encryptedObjectStore) CreateSignedURL(bucket, key string, ttl time.Duration) (string, error) {
	return o.backend.CreateSignedURL(bucket, key, ttl)
}

func (o *encryptedObjectStore) isObjectEncrypted(key string) bool {
	if o.layout.isRSDObject(key) {
		return false
	}

	if !o.layout.isAuxiliaryObject(key) {
		return true
	}

	if o.layout.isPublicObject(key) {
		return false
	}

	return true
}
