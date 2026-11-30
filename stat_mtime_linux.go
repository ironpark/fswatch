//go:build linux

package fswatch

import "syscall"

func statMtime(st *syscall.Stat_t) (int64, int32) {
	return int64(st.Mtim.Sec), int32(st.Mtim.Nsec)
}
