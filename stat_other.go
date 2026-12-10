//go:build !darwin && !linux && !freebsd && !windows

package fswatch

import (
	"io/fs"
	"os"
)

func stat(path string) stamp {
	st, _ := statResult(path)
	return st
}

// statResult leaves stamp.ino 0: there is no portable inode number here.
func statResult(path string) (stamp, bool) {
	fi, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return stamp{}, true
		}
		return stamp{}, false
	}
	mt := fi.ModTime()
	flags := stampExist
	var size int64
	if fi.IsDir() {
		flags |= stampDir
	}
	if fi.Mode()&fs.ModeType == 0 {
		flags |= stampRegular
		size = fi.Size()
	}
	return stamp{modSec: mt.Unix(), size: size, modNsec: int32(mt.Nanosecond()), flags: flags}, true
}

// isDir reports whether path is a directory, not following a link.
func isDir(path string) bool {
	fi, err := os.Lstat(path)
	return err == nil && fi.IsDir()
}

// isSymlink reports whether path currently exists as a symbolic link.
func isSymlink(path string) bool {
	fi, err := os.Lstat(path)
	return err == nil && fi.Mode()&os.ModeSymlink != 0
}
