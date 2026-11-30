package fswatch

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"unicode/utf16"
)

func encodeNotifyRecord(name string, padTo int, next uint32) []byte {
	u16 := utf16.Encode([]rune(name))
	nameLen := len(u16) * 2
	size := 12 + nameLen
	if padTo > size {
		size = padTo
	}
	rec := make([]byte, size)
	binary.LittleEndian.PutUint32(rec[0:], next)
	binary.LittleEndian.PutUint32(rec[4:], 1)
	binary.LittleEndian.PutUint32(rec[8:], uint32(nameLen))
	for i, r := range u16 {
		binary.LittleEndian.PutUint16(rec[12+2*i:], r)
	}
	return rec
}

func TestParseNotifyBounds(t *testing.T) {
	// Valid single record "a.go".
	rec := encodeNotifyRecord("a.go", 0, 0)
	got := parseNotify(`C:\dir`, rec)
	want := []string{filepath.Join(`C:\dir`, "a.go")}
	if !slices.Equal(got, want) {
		t.Fatalf("valid = %v, want %v", got, want)
	}

	// FileNameLength exceeding buffer must stop without panic.
	badLen := slices.Clone(rec)
	binary.LittleEndian.PutUint32(badLen[8:], 100)
	if got := parseNotify(`C:\dir`, badLen); len(got) != 0 {
		t.Fatalf("oversized name = %v, want empty", got)
	}

	// Odd FileNameLength (invalid UTF-16 byte count) must stop cleanly.
	oddLen := slices.Clone(rec)
	binary.LittleEndian.PutUint32(oddLen[8:], 7)
	if got := parseNotify(`C:\dir`, oddLen); len(got) != 0 {
		t.Fatalf("odd nameLen = %v, want empty", got)
	}

	// Non-progressing NextEntryOffset (smaller than header+name) must stop without looping.
	badNext := slices.Clone(rec)
	binary.LittleEndian.PutUint32(badNext[0:], 4)
	if got := parseNotify(`C:\dir`, badNext); !slices.Equal(got, want) {
		t.Fatalf("bad next = %v, want %v", got, want)
	}

	// Truncated header (< 12 bytes) and empty buffer must return empty without panic.
	for _, n := range []int{0, 4, 11} {
		if got := parseNotify(`C:\dir`, make([]byte, n)); len(got) != 0 {
			t.Fatalf("short buf(%d) = %v, want empty", n, got)
		}
	}
}

func TestParseNotifyMultiRecordChain(t *testing.T) {
	// 3-record chain with 4-byte aligned padding between records and Unicode names.
	r1 := encodeNotifyRecord("a.go", 24, 24)      // header(12)+name(8)=20, padded to 24
	r2 := encodeNotifyRecord(`sub\b.txt`, 32, 32) // header(12)+name(18)=30, padded to 32
	r3 := encodeNotifyRecord(`dir\файл.go`, 0, 0) // last record, next=0
	buf := slices.Concat(r1, r2, r3)

	got := parseNotify(`C:\dir`, buf)
	want := []string{
		filepath.Join(`C:\dir`, "a.go"),
		filepath.Join(`C:\dir`, `sub\b.txt`),
		filepath.Join(`C:\dir`, `dir\файл.go`),
	}
	if !slices.Equal(got, want) {
		t.Fatalf("multi-record = %v, want %v", got, want)
	}

	// NextEntryOffset pointing past end of buffer stops after the valid prefix.
	overrun := slices.Concat(
		encodeNotifyRecord("first.go", 32, 32),
		encodeNotifyRecord("second.go", 32, 999),
	)
	got = parseNotify(`C:\dir`, overrun)
	wantOverrun := []string{
		filepath.Join(`C:\dir`, "first.go"),
		filepath.Join(`C:\dir`, "second.go"),
	}
	if !slices.Equal(got, wantOverrun) {
		t.Fatalf("overrun next = %v, want %v", got, wantOverrun)
	}

	// Second record with odd nameLen keeps first record and stops cleanly.
	rBad := encodeNotifyRecord("bad.go", 0, 0)
	binary.LittleEndian.PutUint32(rBad[8:], 5)
	mixed := slices.Concat(encodeNotifyRecord("ok.go", 24, 24), rBad)
	got = parseNotify(`C:\dir`, mixed)
	if !slices.Equal(got, []string{filepath.Join(`C:\dir`, "ok.go")}) {
		t.Fatalf("odd second record = %v, want [C:\\dir\\ok.go]", got)
	}
}

func TestWithinWindowsPaths(t *testing.T) {
	if within(".", "C:foo") || within(".", `C:\foo`) || within(".", `\foo`) || within(".", "/foo") {
		t.Error("within('.', drive-relative or root-relative) must be false")
	}
	if !within(".", `a\b`) || !within(`C:\`, `C:\a`) || within(`C:\a`, `C:\ab`) || !within(`C:\a`, `C:\a\b`) {
		t.Error("within for Windows paths is wrong")
	}
}

func TestRdcwWatchTreesMissingAndNonDir(t *testing.T) {
	s, err := newSource(true, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	ts, ok := s.(treeSource)
	if !ok {
		t.Fatal("Windows source must implement treeSource")
	}

	missing := filepath.Join(t.TempDir(), "missing")
	if err := ts.watchTrees([]string{missing}, 100); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing root error = %v, want os.ErrNotExist", err)
	}

	file := filepath.Join(t.TempDir(), "file.txt")
	write(t, file, "x")
	if err := ts.watchTrees([]string{file}, 100); !errors.Is(err, errorDirectory) {
		t.Fatalf("file root error = %v, want ERROR_DIRECTORY", err)
	}
}
