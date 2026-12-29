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

package logging

import (
	"io"
	"os"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	velerov1api "github.com/velero-io/velero/pkg/apis/velero/v1"
	"github.com/velero-io/velero/pkg/compression"
	velerotest "github.com/velero-io/velero/pkg/test"
)

func TestDualModeLogger(t *testing.T) {
	for _, format := range []velerov1api.StorageFormat{velerov1api.BackupStorageFormat10, velerov1api.BackupStorageFormat20} {
		t.Run(string(format), func(t *testing.T) {
			compressor, err := compression.NewFactory(format)
			require.NoError(t, err)
			testDualModeLogger(t, compressor)
		})
	}
}

func testDualModeLogger(t *testing.T, compressor compression.Factory) {
	t.Helper()

	logMsgExpect := "Expected message in log"
	logMsgUnexpect := "Unexpected message in log"

	logger, err := NewTempFileLogger(logrus.DebugLevel, FormatText, nil, logrus.Fields{}, compressor)
	require.NoError(t, err)

	logger.Info(logMsgExpect)

	logger.DoneForPersist(velerotest.NewLogger())

	logger.Info(logMsgUnexpect)

	logFile, err := logger.GetPersistFile()
	require.NoError(t, err)

	logStr, err := readLogString(logFile, compressor)
	require.NoError(t, err)

	assert.Contains(t, logStr, logMsgExpect)
	assert.NotContains(t, logStr, logMsgUnexpect)

	logger.Dispose(velerotest.NewLogger())

	_, err = os.Stat(logFile.Name())

	assert.True(t, os.IsNotExist(err))
}

func readLogString(file *os.File, compressor compression.Factory) (string, error) {
	cr, err := compressor.NewReader(file)
	if err != nil {
		return "", err
	}
	defer cr.Close()

	data, err := io.ReadAll(cr)
	return string(data), err
}
