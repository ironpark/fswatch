//go:build windows

package fswatch

import (
	"io/fs"
	"os"
	"syscall"
	"unicode/utf16"
	"unsafe"
)

// utf16Into encodes s as a NUL-terminated UTF-16 slice in dst if it fits
// and contains no embedded NUL byte.
func utf16Into(dst []uint16, s string) (*uint16, bool) {
	n := 0
	for _, r := range s {
		if r == 0 {
			return nil, false
		}
		if r >= 0x10000 {
			if n+2 >= len(dst) {
				return nil, false
			}
			r1, r2 := utf16.EncodeRune(r)
			dst[n] = uint16(r1)
			dst[n+1] = uint16(r2)
			n += 2
		} else {
			if n+1 >= len(dst) {
				return nil, false
			}
			dst[n] = uint16(r)
			n++
		}
	}
	dst[n] = 0
	return &dst[0], true
}

func stat(path string) stamp {
	st, _ := statResult(path)
	return st
}

// statResult leaves stamp.ino 0: Windows file IDs need an open handle,
// which a scan of every path cannot afford.
func statResult(path string) (stamp, bool) {
	var buf [260]uint16
	if len(path) < 248 {
		if p, ok := utf16Into(buf[:], path); ok {
			var fa syscall.Win32FileAttributeData
			err := syscall.GetFileAttributesEx(p, syscall.GetFileExInfoStandard, (*byte)(unsafe.Pointer(&fa)))
			if err == nil {
				if fa.FileAttributes&syscall.FILE_ATTRIBUTE_REPARSE_POINT == 0 {
					nsec := fa.LastWriteTime.Nanoseconds()
					sec := nsec / 1e9
					rem := int32(nsec % 1e9)
					if rem < 0 {
						sec--
						rem += 1e9
					}
					flags := stampExist
					var size int64
					if fa.FileAttributes&syscall.FILE_ATTRIBUTE_DIRECTORY != 0 {
						flags |= stampDir
					} else {
						flags |= stampRegular
						size = int64(fa.FileSizeHigh)<<32 | int64(fa.FileSizeLow)
					}
					return stamp{modSec: sec, size: size, modNsec: rem, flags: flags}, true
				}
				// Reparse point (symlink/junction): fall back to os.Stat to follow target.
			} else if err == syscall.ERROR_FILE_NOT_FOUND || err == syscall.ERROR_PATH_NOT_FOUND {
				return stamp{}, true
			}
			// Other errors (e.g. ERROR_SHARING_VIOLATION): fall back to os.Stat.
		}
	}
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

// isDir reports whether path is a directory, not following a link or junction.
func isDir(path string) bool {
	var buf [260]uint16
	if len(path) < 248 {
		if p, ok := utf16Into(buf[:], path); ok {
			var fa syscall.Win32FileAttributeData
			if err := syscall.GetFileAttributesEx(p, syscall.GetFileExInfoStandard, (*byte)(unsafe.Pointer(&fa))); err == nil {
				return fa.FileAttributes&syscall.FILE_ATTRIBUTE_DIRECTORY != 0 &&
					fa.FileAttributes&syscall.FILE_ATTRIBUTE_REPARSE_POINT == 0
			}
			return false
		}
	}
	fi, err := os.Lstat(path)
	return err == nil && fi.IsDir()
}

// isSymlink reports whether path currently exists as a symlink or reparse point.
func isSymlink(path string) bool {
	var buf [260]uint16
	if len(path) < 248 {
		if p, ok := utf16Into(buf[:], path); ok {
			var fa syscall.Win32FileAttributeData
			if err := syscall.GetFileAttributesEx(p, syscall.GetFileExInfoStandard, (*byte)(unsafe.Pointer(&fa))); err == nil {
				return fa.FileAttributes&syscall.FILE_ATTRIBUTE_REPARSE_POINT != 0
			}
			return false
		}
	}
	fi, err := os.Lstat(path)
	return err == nil && fi.Mode()&os.ModeSymlink != 0
}
