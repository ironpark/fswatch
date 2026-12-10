//go:build freebsd || openbsd || netbsd || dragonfly

package fswatch

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"
)

func openKqueue(t *testing.T, recursive bool, skip func(string) bool) *kqueueSource {
	t.Helper()
	src, err := newSource(recursive, skip)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(src.close)
	return src.(*kqueueSource)
}

func TestKqueueWatchTreesRollback(t *testing.T) {
	dir := t.TempDir()
	real := filepath.Join(dir, "real")
	file := filepath.Join(real, "a", "f")
	mkfiles(t, real, map[string]string{"a/f": "before"})
	link := filepath.Join(dir, "link")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	s := openKqueue(t, true, nil)
	if err := s.watchTrees([]string{link}, 2); err != nil {
		t.Fatal(err)
	}

	large := filepath.Join(dir, "large")
	mkdir(t, filepath.Join(large, "a", "b"))
	for _, tc := range []struct {
		root string
		want error
	}{
		{large, errTooManyDirs},
		{file, syscall.ENOTDIR},
		{filepath.Join(dir, "absent"), os.ErrNotExist},
	} {
		if err := s.watchTrees([]string{tc.root}, 2); !errors.Is(err, tc.want) {
			t.Fatalf("watchTrees(%q) = %v, want %v", tc.root, err, tc.want)
		}
	}
	write(t, file, "after")
	reported(t, s, "previous registration after rollback", filepath.Join(link, "a", "f"))
}

func TestKqueueTreeRootGone(t *testing.T) {
	for _, op := range []string{"remove", "rename"} {
		t.Run(op, func(t *testing.T) {
			dir := t.TempDir()
			root := filepath.Join(dir, "root")
			mkdir(t, root)
			s := openKqueue(t, true, nil)
			if err := s.watchTrees([]string{dir, root}, 2); err != nil {
				t.Fatal(err)
			}
			if op == "remove" {
				remove(t, root)
			} else {
				rename(t, root, filepath.Join(dir, "moved"))
			}
			select {
			case <-s.done:
				if _, _, err := s.take(); err == nil {
					t.Fatal("lost explicit root without reporting an error")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("source kept running after root disappeared")
			}
		})
	}
}

func TestKqueueNewDirectories(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "root")
	mkdir(t, root)
	s := openKqueue(t, true, func(p string) bool { return filepath.Base(p) == "skip" })
	if err := s.watchWithParents([]string{root}, []string{base}); err != nil {
		t.Fatal(err)
	}
	// Move in an already-populated tree. Its descendants must be registered
	// by the time the directory change is reported.
	staging := filepath.Join(base, "staging")
	mkfiles(t, staging, map[string]string{"nested/f": "", "skip/f": ""})
	moved := filepath.Join(root, "moved")
	rename(t, staging, moved)
	sibling := filepath.Join(base, "sibling")
	mkfiles(t, sibling, map[string]string{"f": ""})
	reported(t, s, "move in a populated tree", moved, sibling)
	write(t, filepath.Join(moved, "skip", "f"), "ignored")
	write(t, filepath.Join(sibling, "f"), "parent-only")
	select {
	case <-s.wake():
		p, all, err := s.take()
		t.Fatalf("unexpected wake below excluded directories: %v, all=%t, err=%v", p, all, err)
	case <-time.After(150 * time.Millisecond):
	}
	file := filepath.Join(moved, "nested", "f")
	write(t, file, "watched")
	reported(t, s, "in-place write below moved directory", file)
}

func TestKqueueDynamicMaxDirs(t *testing.T) {
	root := t.TempDir()
	s := openKqueue(t, true, nil)
	if err := s.watchTrees([]string{root}, 1); err != nil {
		t.Fatal(err)
	}
	mkdir(t, filepath.Join(root, "overflow"))
	select {
	case <-s.done:
		if _, _, err := s.take(); !errors.Is(err, errTooManyDirs) {
			t.Fatalf("dynamic registration = %v, want errTooManyDirs", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("dynamic registration exceeded MaxDirs without failing")
	}
}

func TestKqueueParentReattachesReplacedRoot(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "root")
	stage := filepath.Join(parent, "stage")
	mkfiles(t, root, map[string]string{"file": "old"})
	mkfiles(t, stage, map[string]string{"file": "new"})
	s := openKqueue(t, false, nil)
	if err := s.watchWithParents([]string{root}, []string{parent}); err != nil {
		t.Fatal(err)
	}
	rename(t, root, filepath.Join(parent, "previous"))
	rename(t, stage, root)
	reported(t, s, "replacement under a parent-only watch", root)
	file := filepath.Join(root, "file")
	write(t, file, "changed in place")
	reported(t, s, "write in replacement", file)
}

func TestKqueueCloseIdle(t *testing.T) {
	s := openKqueue(t, false, nil)
	root := t.TempDir()
	write(t, filepath.Join(root, "f"), "x")
	if err := s.watch([]string{root}); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		s.close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("close did not wake kevent")
	}
	if n := len(s.fds); n != 0 {
		t.Errorf("close left %d registered vnodes", n)
	}
	if err := s.watch(nil); !errors.Is(err, os.ErrClosed) {
		t.Errorf("watch after close = %v, want os.ErrClosed", err)
	}
}

func TestKqueueFileDescriptorLimit(t *testing.T) {
	// Change the descriptor limit in a subprocess so other tests can run
	// with the caller's limits.
	const child = "FSWATCH_TEST_KQUEUE_FD_LIMIT"
	if os.Getenv(child) == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestKqueueFileDescriptorLimit$")
		cmd.Env = append(os.Environ(), child+"=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("descriptor limit subprocess: %v\n%s", err, out)
		}
		return
	}
	dir := t.TempDir()
	mkdir(t, filepath.Join(dir, "a", "b"))
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		t.Fatal(err)
	}
	limit.Cur = min(limit.Cur, 32)
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		t.Fatal(err)
	}
	// Leave room for kqueue and the pipe, then exhaust the remaining fds
	// opening watched files.
	for i := range 40 {
		write(t, filepath.Join(dir, strconv.Itoa(i)), "x")
	}
	tree := NewTree(TreeOptions{})
	tree.Add(dir)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := tree.Run(ctx, make(chan TreeBatch))
	if !errors.Is(err, ErrUnwatched) || !errors.Is(err, syscall.EMFILE) {
		t.Fatalf("Tree.Run = %v, want ErrUnwatched wrapping EMFILE", err)
	}
	w := New(testOptions(t, false))
	w.Add(dir)
	out := start(t, w)
	if st := w.Stats(); st.Mode != "poll" || !errors.Is(st.FallbackErr, syscall.EMFILE) {
		t.Fatalf("Watcher mode = %q, fallback error = %v, want poll and EMFILE", st.Mode, st.FallbackErr)
	}
	after := filepath.Join(dir, "after")
	write(t, after, "changed")
	expect(t, out, "poll after descriptor exhaustion", ev(Create, after))
}
