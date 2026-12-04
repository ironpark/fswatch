//go:build !unix && !windows

package fswatch

import "os"

// readFile opens name and verifies via fstat that it is a regular file
// before reading on platforms without unix O_NONBLOCK (such as js/wasm,
// wasip1, and plan9).
func readFile(name string, maxSize int64) ([]byte, error) {
	f, err := os.Open(name)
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
