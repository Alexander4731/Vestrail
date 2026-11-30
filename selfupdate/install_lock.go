package selfupdate

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

var ErrInstallLockHeld = errors.New("已有实例正在使用此安装目录")

type InstallLock struct {
	file *os.File
	dir  string
}

func (l *InstallLock) Close() error { return l.file.Close() }

// AcquireInstallLock holds exclusive ownership until Close. The lock file is retained.
func AcquireInstallLock(dir string) (*InstallLock, error) {
	file, err := os.OpenFile(filepath.Join(dir, ".vestrail-install.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("打开安装目录锁: %w", err)
	}
	if err := lockInstallFile(file); err != nil {
		file.Close()
		return nil, fmt.Errorf("获取安装目录锁: %w", err)
	}
	return &InstallLock{file: file, dir: dir}, nil
}

// RecoverLaunchPath restores a missing executable after an interrupted rename.
// The caller owns the installation lock. A hard link publishes the backup
// without replacing a current executable or removing the only backup.
func RecoverLaunchPath(current string) error {
	if _, err := os.Lstat(current); err == nil {
		return nil
	} else if !os.IsNotExist(err) {
		return err
	}
	paths := pathsForExecutable(current)
	if _, ok := readMarker(paths.Marker); !ok {
		return fmt.Errorf("启动程序缺失且无有效升级标记，检查备份 %s", paths.Old)
	}
	backup, err := os.Lstat(paths.Old)
	if err != nil || !backup.Mode().IsRegular() {
		return fmt.Errorf("启动程序和可用备份缺失，检查 %s.failed", current)
	}
	return os.Link(paths.Old, current)
}
