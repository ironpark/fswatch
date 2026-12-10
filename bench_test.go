package fswatch

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func BenchmarkQuietScan4096(b *testing.B) {
	dir := b.TempDir()
	for i := range 64 {
		sub := filepath.Join(dir, fmt.Sprintf("d%02d", i))
		if err := os.MkdirAll(sub, 0o755); err != nil {
			b.Fatal(err)
		}
		for j := range 64 {
			p := filepath.Join(sub, fmt.Sprintf("f%02d.go", j))
			if err := os.WriteFile(p, []byte("package p\n"), 0o644); err != nil {
				b.Fatal(err)
			}
		}
	}
	w := New(Options{NoNotify: true, Recursive: true})
	w.Add(dir)
	w.check(false, nil)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		w.check(false, nil)
	}
}

func BenchmarkRelistUnchangedDir(b *testing.B) {
	dir := b.TempDir()
	var target string
	for i := range 256 {
		sub := filepath.Join(dir, fmt.Sprintf("d%03d", i))
		if err := os.MkdirAll(sub, 0o755); err != nil {
			b.Fatal(err)
		}
		if i == 0 {
			target = sub
		}
		for j := range 8 {
			p := filepath.Join(sub, fmt.Sprintf("f%02d.go", j))
			if err := os.WriteFile(p, []byte("package p\n"), 0o644); err != nil {
				b.Fatal(err)
			}
		}
	}
	w := New(Options{NoNotify: true, Recursive: true})
	w.Add(dir)
	relist := map[string]bool{target: true}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		w.reconcileMu.Lock()
		_ = w.relistDirs(relist, nil, false)
		w.reconcileMu.Unlock()
	}
}

func BenchmarkAddSingleFiles(b *testing.B) {
	dir := b.TempDir()
	paths := make([]string, 256)
	for i := range paths {
		p := filepath.Join(dir, fmt.Sprintf("f%03d.go", i))
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			b.Fatal(err)
		}
		paths[i] = p
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		w := New(Options{NoNotify: true})
		for _, p := range paths {
			w.Add(p)
		}
	}
}

func BenchmarkScanDirHighIgnore(b *testing.B) {
	dir := b.TempDir()
	for i := range 1024 {
		p := filepath.Join(dir, fmt.Sprintf("f%04d.swp", i))
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			b.Fatal(err)
		}
	}
	w := New(Options{NoNotify: true, Ignore: DefaultIgnore()})

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		res := w.scanDir(dir, dir)
		if res.err != nil || len(res.entries) != 0 {
			b.Fatalf("unexpected res: %+v", res)
		}
	}
}

func BenchmarkIgnoreMatchDefault(b *testing.B) {
	ig := DefaultIgnore()
	paths := []string{
		"/work/project/internal/pkg/service/handler.go",
		"/work/project/web/node_modules/react/index.js",
		"/work/project/src/main.go~",
		"/work/project/src/.main.go.swp",
		"/work/project/docs/README.md",
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for _, p := range paths {
			_ = ig.Ignore(p, false)
		}
	}
}

func BenchmarkBatchMerge(b *testing.B) {
	t0 := time.Now()
	base := make([]Event, 4096)
	for i := range base {
		base[i] = Event{Path: fmt.Sprintf("/work/d%02d/f%04d.go", i/64, i), Op: Write}
	}
	delta := make([]Event, 32)
	for i := range delta {
		delta[i] = Event{Path: fmt.Sprintf("/work/d%02d/f%04d.go", (i*100)/64, i*100), Op: Write}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		dst := Batch{At: t0, Changes: slices.Clone(base)}
		dst.merge(Batch{At: t0, Changes: delta})
		if len(dst.Changes) != len(base) {
			b.Fatalf("len = %d", len(dst.Changes))
		}
	}
}

func BenchmarkReadFile1MiB(b *testing.B) {
	dir := b.TempDir()
	p := filepath.Join(dir, "big.bin")
	if err := os.WriteFile(p, make([]byte, 1<<20), 0o644); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		data, err := readFile(p, 0)
		if err != nil || len(data) != 1<<20 {
			b.Fatalf("readFile: %d, %v", len(data), err)
		}
	}
}

func BenchmarkTreeRootOfNilIgnore(b *testing.B) {
	tree := NewTree(TreeOptions{})
	roots := []string{filepath.FromSlash("/work/project")}
	path := filepath.FromSlash("/work/project/a/b/c/d/e/file.go")

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if r, ok := tree.rootOf(roots, path); !ok || r != roots[0] {
			b.Fatalf("rootOf = (%q, %v)", r, ok)
		}
	}
}

func BenchmarkTreeRootOfDefaultIgnore(b *testing.B) {
	tree := NewTree(TreeOptions{Ignore: DefaultIgnore()})
	roots := []string{filepath.FromSlash("/work/project")}
	path := filepath.FromSlash("/work/project/a/b/c/d/e/file.go")

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if r, ok := tree.rootOf(roots, path); !ok || r != roots[0] {
			b.Fatalf("rootOf = (%q, %v)", r, ok)
		}
	}
}

func BenchmarkRootForMultiRoot(b *testing.B) {
	w := New(Options{NoNotify: true})
	roots := make([]string, 512)
	for i := range roots {
		roots[i] = filepath.FromSlash(fmt.Sprintf("/work/pkg%03d", i))
	}
	w.Set(roots)
	target := filepath.FromSlash("/work/pkg255/sub/deep/file.go")
	want := filepath.FromSlash("/work/pkg255")

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		w.mu.Lock()
		r := w.rootForLocked(target)
		w.mu.Unlock()
		if r != want {
			b.Fatalf("rootForLocked = %q", r)
		}
	}
}

func BenchmarkAddGitSubdirs(b *testing.B) {
	if _, err := exec.LookPath("git"); err != nil {
		b.Skip("no git")
	}
	root := b.TempDir()
	if out, err := exec.Command("git", "-C", root, "init", "-q").CombinedOutput(); err != nil {
		b.Fatalf("git init: %v\n%s", err, out)
	}
	if err := os.WriteFile(filepath.Join(root, ".gitignore"), []byte("*.log\n"), 0o644); err != nil {
		b.Fatal(err)
	}
	for i := range 32 {
		sub := filepath.Join(root, fmt.Sprintf("d%02d", i))
		if err := os.MkdirAll(sub, 0o755); err != nil {
			b.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sub, "a.go"), []byte("package a\n"), 0o644); err != nil {
			b.Fatal(err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		ig, err := NewIgnore(IgnoreOptions{Defaults: true, Git: true})
		if err != nil {
			b.Fatal(err)
		}
		w := New(Options{NoNotify: true, Recursive: true, Ignore: ig})
		w.Add(root)
		_, _ = w.Sync(context.Background())
		_ = ig.Close()
	}
}
