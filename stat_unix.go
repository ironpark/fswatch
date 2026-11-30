//go:build darwin || linux || freebsd

package fswatch

import "syscall"

func stat(path string) stamp {
	var st syscall.Stat_t
	for {
		err := syscall.Stat(path, &st)
		if err == nil {
			break
		}
		if err == syscall.EINTR {
			continue
		}
		return stamp{}
	}
	sec, nsec := statMtime(&st)
	flags := stampExist
	var size int64
	switch st.Mode & syscall.S_IFMT {
	case syscall.S_IFDIR:
		flags |= stampDir
	case syscall.S_IFREG:
		flags |= stampRegular
		size = st.Size
	}
	return stamp{modSec: sec, size: size, modNsec: nsec, flags: flags}
}

// isDir reports whether path is a directory, not following a link.
func isDir(path string) bool {
	var st syscall.Stat_t
	for {
		err := syscall.Lstat(path, &st)
		if err == nil {
			return st.Mode&syscall.S_IFMT == syscall.S_IFDIR
		}
		if err == syscall.EINTR {
			continue
		}
		return false
	}
}
