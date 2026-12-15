/*
Copyright 2018 the Velero contributors.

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
	"fmt"
	"path"
	"strings"

	velerov1api "github.com/velero-io/velero/pkg/apis/velero/v1"
)

const (
	backupStoreV2Prefix = "v2"
)

// BackupStoreLayout defines how Velero's persisted files map to
// keys in an backup storage.
type BackupStoreLayout struct {
	formatVersion velerov1api.StorageFormat
	rootPrefix    string
	subdirs       map[string]string
}

func NewBackupStoreLayout(prefix string) *BackupStoreLayout {
	return newBackupStoreLayoutWithVersion(prefix, velerov1api.BackupStorageFormat10)
}

func NewBackupStoreLayoutV2(prefix string) *BackupStoreLayout {
	return newBackupStoreLayoutWithVersion(prefix, velerov1api.BackupStorageFormat20)
}

func newBackupStoreLayoutWithVersion(prefix string, version velerov1api.StorageFormat) *BackupStoreLayout {
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix = prefix + "/"
	}

	if version == velerov1api.BackupStorageFormat20 {
		prefix = prefix + backupStoreV2Prefix + "/"
	}

	subdirs := map[string]string{
		".":        prefix + "/",
		"backups":  path.Join(prefix, "backups") + "/",
		"restores": path.Join(prefix, "restores") + "/",
		"metadata": path.Join(prefix, "metadata") + "/",
		"plugins":  path.Join(prefix, "plugins") + "/",
		"kopia":    path.Join(prefix, "kopia") + "/",
	}

	return &BackupStoreLayout{
		formatVersion: version,
		rootPrefix:    prefix,
		subdirs:       subdirs,
	}
}

func (l *BackupStoreLayout) getShortKey(key string) string {
	return strings.Trim(key, l.rootPrefix)
}

func (l *BackupStoreLayout) isValidSubdir(name string) bool {
	_, ok := l.subdirs[name]
	return ok
}

func (l *BackupStoreLayout) getBackupDir(backup string) string {
	return path.Join(l.subdirs["backups"], backup) + "/"
}

func (l *BackupStoreLayout) getRestoreDir(restore string) string {
	return path.Join(l.subdirs["restores"], restore) + "/"
}

func (l *BackupStoreLayout) getRootDescriptorKey() string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["."], "velero-storage.json")
	default:
		return ""
	}
}

func (l *BackupStoreLayout) getBackupMetadataKey(backup string) string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat10:
		return path.Join(l.subdirs["backups"], backup, "velero-backup.json")
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["backups"], backup, "velero-backup.data")
	default:
		return ""
	}
}

func (l *BackupStoreLayout) getBackupContentsKey(backup string) string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat10:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s.tar.gz", backup))
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-resources.data", backup))
	default:
		return ""
	}
}

func (l *BackupStoreLayout) getBackupLogKey(backup string) string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat10:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-logs.gz", backup))
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-logs.data", backup))
	default:
		return ""
	}
}

func (l *BackupStoreLayout) getPodVolumeBackupsKey(backup string) string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat10:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-podvolumebackups.json.gz", backup))
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-podvolumebackups.data", backup))
	default:
		return ""
	}
}

func (l *BackupStoreLayout) getBackupVolumeSnapshotsKey(backup string) string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat10:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-volumesnapshots.json.gz", backup))
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-volumesnapshots.data", backup))
	default:
		return ""
	}
}

func (l *BackupStoreLayout) getBackupItemOperationsKey(backup string) string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat10:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-itemoperations.json.gz", backup))
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-itemoperations.data", backup))
	default:
		return ""
	}
}

func (l *BackupStoreLayout) getBackupResourceListKey(backup string) string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat10:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-resource-list.json.gz", backup))
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-resource-list.data", backup))
	default:
		return ""
	}
}

func (l *BackupStoreLayout) getRestoreLogKey(restore string) string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat10:
		return path.Join(l.subdirs["restores"], restore, fmt.Sprintf("restore-%s-logs.gz", restore))
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["restores"], restore, fmt.Sprintf("restore-%s-logs.data", restore))
	default:
		return ""
	}
}

func (l *BackupStoreLayout) getRestoreResultsKey(restore string) string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat10:
		return path.Join(l.subdirs["restores"], restore, fmt.Sprintf("restore-%s-results.gz", restore))
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["restores"], restore, fmt.Sprintf("restore-%s-results.data", restore))
	default:
		return ""
	}
}

func (l *BackupStoreLayout) getRestoreResourceListKey(restore string) string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat10:
		return path.Join(l.subdirs["restores"], restore, fmt.Sprintf("restore-%s-resource-list.json.gz", restore))
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["restores"], restore, fmt.Sprintf("restore-%s-resource-list.data", restore))
	default:
		return ""
	}
}

func (l *BackupStoreLayout) getRestoreItemOperationsKey(restore string) string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat10:
		return path.Join(l.subdirs["restores"], restore, fmt.Sprintf("restore-%s-itemoperations.json.gz", restore))
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["restores"], restore, fmt.Sprintf("restore-%s-itemoperations.data", restore))
	default:
		return ""
	}
}

func (l *BackupStoreLayout) getCSIVolumeSnapshotKey(backup string) string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat10:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-csi-volumesnapshots.json.gz", backup))
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-csi-volumesnapshots.data", backup))
	default:
		return ""
	}
}

func (l *BackupStoreLayout) getCSIVolumeSnapshotContentsKey(backup string) string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat10:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-csi-volumesnapshotcontents.json.gz", backup))
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-csi-volumesnapshotcontents.data", backup))
	default:
		return ""
	}
}

func (l *BackupStoreLayout) getCSIVolumeSnapshotClassesKey(backup string) string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat10:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-csi-volumesnapshotclasses.json.gz", backup))
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-csi-volumesnapshotclasses.json.data", backup))
	default:
		return ""
	}
}

func (l *BackupStoreLayout) getBackupResultsKey(backup string) string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat10:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-results.gz", backup))
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-results.data", backup))
	default:
		return ""
	}
}

func (l *BackupStoreLayout) getBackupVolumeInfoKey(backup string) string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat10:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-volumeinfo.json.gz", backup))
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-volumeinfo.data", backup))
	default:
		return ""
	}
}

func (l *BackupStoreLayout) getRestoreVolumeInfoKey(restore string) string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat10:
		return path.Join(l.subdirs["restores"], restore, fmt.Sprintf("%s-volumeinfo.json.gz", restore))
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["restores"], restore, fmt.Sprintf("%s-volumeinfo.data", restore))
	default:
		return ""
	}
}

func (l *BackupStoreLayout) getBackupPubliKey(backup string) string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["backups"], backup, fmt.Sprintf("%s-public.json", backup))
	default:
		return ""
	}
}

func (l *BackupStoreLayout) getRestorePubliKey(restore string) string {
	switch l.formatVersion {
	case velerov1api.BackupStorageFormat20:
		return path.Join(l.subdirs["restores"], restore, fmt.Sprintf("restore-%s-public.json", restore))
	default:
		return ""
	}
}

func (l *BackupStoreLayout) isAuxiliaryObject(key string) bool {
	if strings.HasSuffix(key, "-resource-list.data") {
		return true
	}

	if strings.HasSuffix(key, "-logs.data") {
		return true
	}

	return l.isPublicObject(key)
}

func (l *BackupStoreLayout) isPublicObject(key string) bool {
	if strings.HasSuffix(key, "-public.json") {
		return true
	}

	return false
}

func (l *BackupStoreLayout) isRSDObject(key string) bool {
	if strings.HasSuffix(key, "velero-storage.json") {
		return true
	}

	return false
}
