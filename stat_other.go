//go:build !darwin && !linux && !freebsd

package fswatch

import (
	"io/fs"
	"os"
)

func stat(path string) stamp {
	fi, err := os.Stat(path)
	if err != nil {
		return stamp{}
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
	return stamp{modSec: mt.Unix(), size: size, modNsec: int32(mt.Nanosecond()), flags: flags}
}

// isDir reports whether path is a directory, not following a link.
func isDir(path string) bool {
	fi, err := os.Lstat(path)
	return err == nil && fi.IsDir()
}
