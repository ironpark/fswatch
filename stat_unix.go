//go:build darwin || linux || freebsd

package fswatch

import "syscall"

func stat(path string) stamp {
	st, _ := statResult(path)
	return st
}

// statResult returns path's stamp and ok=true when path was definitively
// observed as existing or absent (ENOENT/ENOTDIR). On indeterminate errors
// such as EACCES, EMFILE or EIO, it returns ok=false so scans preserve the
// last known stamp instead of emitting false Remove/Create events.
func statResult(path string) (stamp, bool) {
	var st syscall.Stat_t
	for {
		err := syscall.Stat(path, &st)
		if err == nil {
			break
		}
		if err == syscall.EINTR {
			continue
		}
		if err == syscall.ENOENT || err == syscall.ENOTDIR {
			return stamp{}, true
		}
		return stamp{}, false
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
	return stamp{modSec: sec, size: size, ino: uint64(st.Ino), modNsec: nsec, flags: flags}, true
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

// isSymlink reports whether path currently exists as a symbolic link.
func isSymlink(path string) bool {
	var st syscall.Stat_t
	for {
		err := syscall.Lstat(path, &st)
		if err == nil {
			return st.Mode&syscall.S_IFMT == syscall.S_IFLNK
		}
		if err == syscall.EINTR {
			continue
		}
		return false
	}
}
