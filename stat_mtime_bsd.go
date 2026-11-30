//go:build darwin || freebsd

package fswatch

import "syscall"

func statMtime(st *syscall.Stat_t) (int64, int32) {
	return int64(st.Mtimespec.Sec), int32(st.Mtimespec.Nsec)
}
