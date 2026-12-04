//go:build unix

package fswatch

import (
	"os"
	"syscall"
)

// readFile opens name non-blocking and verifies via fstat that it is a
// regular file before reading, so a FIFO or device (including one swapped
// in after stat) never blocks the watcher.
func readFile(name string, maxSize int64) ([]byte, error) {
	f, err := os.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, &os.PathError{Op: "read", Path: name, Err: errNotRegular}
	}
	return readRegular(f, fi.Size(), maxSize)
}

func transient(error) bool { return false }
