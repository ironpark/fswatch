package fswatch

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"unsafe"
)

func newMockInotify(recursive bool, skip func(string) bool) (*inotify, *[]int32) {
	nextWD := 0
	byInode := map[dirID]int{}
	var removed []int32
	s := &inotify{
		queue:     newQueue(),
		recursive: recursive,
		skip:      skip,
		done:      make(chan struct{}),
		wds:       map[int32][]wdInfo{},
		dirs:      map[string]int32{},
		asked:     map[string]bool{},
		parents:   map[string]bool{},
	}
	s.addWatchFn = func(dir string) (int, error) {
		fi, err := os.Stat(dir)
		if err != nil {
			return 0, err
		}
		if !fi.IsDir() {
			return 0, syscall.ENOTDIR
		}
		if id, ok := statDirID(dir); ok {
			if wd, exists := byInode[id]; exists {
				return wd, nil
			}
			nextWD++
			byInode[id] = nextWD
			return nextWD, nil
		}
		nextWD++
		return nextWD, nil
	}
	s.rmWatchFn = func(wd int32) {
		removed = append(removed, wd)
		for k, v := range byInode {
			if int32(v) == wd {
				delete(byInode, k)
			}
		}
	}
	return s, &removed
}

func TestInotifyMovedSelfOutsideAndWithin(t *testing.T) {
	t.Run("moved outside cleans up descendants", func(t *testing.T) {
		base := t.TempDir()
		root := filepath.Join(base, "root")
		sub := filepath.Join(root, "sub")
		child := filepath.Join(sub, "child")
		grand := filepath.Join(child, "grand")
		mkdir(t, grand)

		s, removed := newMockInotify(true, nil)
		if err := s.watchTrees([]string{root}, 100); err != nil {
			t.Fatal(err)
		}
		subWD := s.dirs[sub]
		childWD := s.dirs[child]
		grandWD := s.dirs[grand]

		// Move sub outside the watched root.
		outside := filepath.Join(base, "outside")
		rename(t, sub, outside)

		s.event(subWD, syscall.IN_MOVE_SELF, "")

		s.mu.Lock()
		_, hasSub := s.dirs[sub]
		_, hasChild := s.dirs[child]
		_, hasGrand := s.dirs[grand]
		_, hasRoot := s.dirs[root]
		wdsLen := len(s.wds)
		s.mu.Unlock()

		if hasSub || hasChild || hasGrand {
			t.Fatalf("stale dirs left after moving outside: sub=%v child=%v grand=%v", hasSub, hasChild, hasGrand)
		}
		if !hasRoot || wdsLen != 1 {
			t.Fatalf("root watch damaged: hasRoot=%v wdsLen=%d", hasRoot, wdsLen)
		}
		for _, wd := range []int32{subWD, childWD, grandWD} {
			if !slices.Contains(*removed, wd) {
				t.Errorf("wd %d was not removed via rmWatch (removed=%v)", wd, *removed)
			}
		}
	})

	t.Run("moved within updates descendant prefixes", func(t *testing.T) {
		base := t.TempDir()
		root := filepath.Join(base, "root")
		sub := filepath.Join(root, "sub")
		child := filepath.Join(sub, "child")
		mkdir(t, child)

		s, removed := newMockInotify(true, nil)
		if err := s.watchTrees([]string{root}, 100); err != nil {
			t.Fatal(err)
		}
		subWD := s.dirs[sub]
		childWD := s.dirs[child]

		moved := filepath.Join(root, "moved")
		movedChild := filepath.Join(moved, "child")
		rename(t, sub, moved)

		// Register the moved directory on the same WD (as IN_MOVED_TO does),
		// then deliver IN_MOVE_SELF before child was re-walked.
		s.mu.Lock()
		if err := s.add(moved); err != nil {
			s.mu.Unlock()
			t.Fatal(err)
		}
		s.mu.Unlock()

		s.event(subWD, syscall.IN_MOVE_SELF, "")

		s.mu.Lock()
		_, hasOldSub := s.dirs[sub]
		_, hasOldChild := s.dirs[child]
		gotMovedWD, hasMoved := s.dirs[moved]
		gotMovedChildWD, hasMovedChild := s.dirs[movedChild]
		s.mu.Unlock()

		if hasOldSub || hasOldChild {
			t.Fatalf("old paths still present: sub=%v child=%v", hasOldSub, hasOldChild)
		}
		if !hasMoved || gotMovedWD != subWD {
			t.Fatalf("moved watch = (%v, %d), want (true, %d)", hasMoved, gotMovedWD, subWD)
		}
		if !hasMovedChild || gotMovedChildWD != childWD {
			t.Fatalf("moved/child watch = (%v, %d), want (true, %d)", hasMovedChild, gotMovedChildWD, childWD)
		}
		if len(*removed) != 0 {
			t.Errorf("rmWatch should not be called for in-tree rename, removed=%v", *removed)
		}
	})
}

func TestInotifyOverflowRebuild(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "root")
	oldDir := filepath.Join(root, "old")
	mkdir(t, oldDir)

	s, _ := newMockInotify(true, nil)
	if err := s.watchTrees([]string{root}, 100); err != nil {
		t.Fatal(err)
	}
	oldWD := s.dirs[oldDir]

	// Replace oldDir with a fresh directory (keeping the old directory alive
	// outside root so the filesystem cannot recycle its inode) and create a
	// new subtree without delivering intermediate inotify events.
	rename(t, oldDir, filepath.Join(base, "old-moved"))
	mkdir(t, oldDir)
	newSub := filepath.Join(root, "added", "deep")
	mkdir(t, newSub)

	s.event(-1, syscall.IN_Q_OVERFLOW, "")

	_, all, err := s.take()
	if err != nil {
		t.Fatalf("unexpected error after overflow rebuild: %v", err)
	}
	if !all {
		t.Fatal("IN_Q_OVERFLOW did not report lost events")
	}

	s.mu.Lock()
	newOldWD, hasOld := s.dirs[oldDir]
	_, hasAdded := s.dirs[filepath.Join(root, "added")]
	_, hasDeep := s.dirs[newSub]
	s.mu.Unlock()

	if !hasOld || newOldWD == oldWD {
		t.Fatalf("replaced dir watch not refreshed: hasOld=%v newWD=%d oldWD=%d", hasOld, newOldWD, oldWD)
	}
	if !hasAdded || !hasDeep {
		t.Fatalf("new subdirs missed by overflow rebuild: added=%v deep=%v", hasAdded, hasDeep)
	}
}

func TestInotifyOverflowRebuildENOSPC(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "root")
	mkdir(t, root)

	s, _ := newMockInotify(true, nil)
	if err := s.watchTrees([]string{root}, 100); err != nil {
		t.Fatal(err)
	}

	mkdir(t, filepath.Join(root, "extra"))
	s.addWatchFn = func(string) (int, error) {
		return 0, syscall.ENOSPC
	}

	s.event(-1, syscall.IN_Q_OVERFLOW, "")

	_, _, err := s.take()
	if !errors.Is(err, errWatchLimit) {
		t.Fatalf("overflow rebuild error = %v, want %v", err, errWatchLimit)
	}
}

func TestInotifyENOSPC(t *testing.T) {
	base := t.TempDir()
	d1 := filepath.Join(base, "d1")
	d2 := filepath.Join(base, "d2")
	mkdir(t, d1)
	mkdir(t, d2)

	s, _ := newMockInotify(true, nil)
	calls := 0
	orig := s.addWatchFn
	s.addWatchFn = func(dir string) (int, error) {
		calls++
		if calls >= 2 {
			return 0, syscall.ENOSPC
		}
		return orig(dir)
	}

	if err := s.watch([]string{d1, d2}); !errors.Is(err, errWatchLimit) {
		t.Fatalf("watch error = %v, want %v", err, errWatchLimit)
	}

	// addTree hitting ENOSPC fails the source.
	sub := filepath.Join(d1, "sub")
	mkdir(t, sub)
	s.addTree(sub)
	if _, _, err := s.take(); !errors.Is(err, errWatchLimit) {
		t.Fatalf("addTree ENOSPC error = %v, want %v", err, errWatchLimit)
	}
}

func TestInotifyParseEventsTruncated(t *testing.T) {
	s, _ := newMockInotify(false, nil)
	s.wds[7] = []wdInfo{{dir: "/watched"}}
	s.dirs["/watched"] = 7

	// Helper to encode a native-endian InotifyEvent + NUL-padded name.
	encode := func(wd int32, mask, nameLen uint32, payload []byte) []byte {
		hdr := syscall.InotifyEvent{Wd: wd, Mask: mask, Len: nameLen}
		raw := unsafe.Slice((*byte)(unsafe.Pointer(&hdr)), syscall.SizeofInotifyEvent)
		out := append([]byte(nil), raw...)
		return append(out, payload...)
	}

	// Valid event followed by a truncated event whose ev.Len > avail.
	goodName := []byte("a.go\x00\x00\x00\x00")
	buf := encode(7, syscall.IN_MODIFY, uint32(len(goodName)), goodName)
	bad := encode(7, syscall.IN_MODIFY, 64, []byte("short"))
	buf = append(buf, bad...)

	s.parseEvents(buf)
	paths, all, err := s.take()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !all {
		t.Fatal("truncated ev.Len > avail did not report lost events")
	}
	if !slices.Equal(paths, []string{"/watched/a.go"}) {
		t.Fatalf("paths before truncation = %v, want [/watched/a.go]", paths)
	}

	// Truncated header shorter than SizeofInotifyEvent reports lost events.
	partial := make([]byte, syscall.SizeofInotifyEvent-1)
	binary.NativeEndian.PutUint32(partial, 7)
	s.parseEvents(partial)
	_, all, err = s.take()
	if err != nil || !all {
		t.Fatalf("partial header take = (all=%v, err=%v), want (true, nil)", all, err)
	}
}

func TestInotifyBelowDotDotAndRootRecovery(t *testing.T) {
	s, _ := newMockInotify(false, nil)
	if s.below(map[string]bool{".": true}, "../newdir") {
		t.Fatal(`below({"."}, "../newdir") = true, want false`)
	}
	if !s.below(map[string]bool{".": true}, "a/b") {
		t.Fatal(`below({"."}, "a/b") = false, want true`)
	}

	// Non-recursive root replacement re-adds the root watch on IN_CREATE|IN_ISDIR.
	base := t.TempDir()
	root := filepath.Join(base, "root")
	mkdir(t, root)
	if err := s.watchWithParents([]string{root}, []string{base}); err != nil {
		t.Fatal(err)
	}
	rootWD := s.dirs[root]
	parentWD := s.dirs[base]
	s.event(rootWD, syscall.IN_DELETE_SELF, "")
	if _, ok := s.dirs[root]; ok {
		t.Fatal("root still in dirs after IN_DELETE_SELF")
	}
	s.event(parentWD, syscall.IN_CREATE|syscall.IN_ISDIR, "root")
	if _, ok := s.dirs[root]; !ok {
		t.Fatal("non-recursive root watch was not re-attached after recreation")
	}

	// Tree mode root deletion fails the source (ErrUnwatched).
	ts, _ := newMockInotify(true, nil)
	if err := ts.watchTrees([]string{root}, 100); err != nil {
		t.Fatal(err)
	}
	ts.event(ts.dirs[root], syscall.IN_DELETE_SELF, "")
	if _, _, err := ts.take(); err == nil {
		t.Fatal("Tree root IN_DELETE_SELF did not fail source")
	}

	// Level-batched skip calls skipBatch once per BFS level instead of per child.
	batchRoot := t.TempDir()
	for i := range 5 {
		mkdir(t, filepath.Join(batchRoot, fmt.Sprintf("d%d", i)))
	}
	bs, _ := newMockInotify(true, nil)
	var batchCalls int
	bs.setSkipBatch(func(dirs []string) []bool {
		batchCalls++
		return make([]bool, len(dirs))
	})
	if err := bs.watchTrees([]string{batchRoot}, 100); err != nil {
		t.Fatal(err)
	}
	if batchCalls != 1 {
		t.Fatalf("skipBatch called %d times for 1 level of 5 dirs, want 1", batchCalls)
	}
}

func TestInotifyWatchWithParentsSiblingIsolation(t *testing.T) {

	base := t.TempDir()
	target := filepath.Join(base, "target")
	mkdir(t, target)

	s, _ := newMockInotify(true, nil)
	if err := s.watchWithParents([]string{target}, []string{base}); err != nil {
		t.Fatal(err)
	}
	baseWD := s.dirs[base]
	targetWD := s.dirs[target]

	// Creating an unrelated sibling directory inside the parent-only watch
	// must NOT recursively watch the sibling or its children.
	sibling := filepath.Join(base, "sibling")
	siblingNested := filepath.Join(sibling, "nested")
	mkdir(t, siblingNested)
	s.event(baseWD, syscall.IN_CREATE|syscall.IN_ISDIR, "sibling")

	s.mu.Lock()
	_, watchedSibling := s.dirs[sibling]
	_, watchedSiblingNested := s.dirs[siblingNested]
	s.mu.Unlock()
	if watchedSibling || watchedSiblingNested {
		t.Fatalf("parent-only watch recursively added sibling: sibling=%v nested=%v", watchedSibling, watchedSiblingNested)
	}

	// Creating a subdirectory inside target (which is in dirs) MUST be
	// recursively watched.
	sub := filepath.Join(target, "sub")
	mkdir(t, sub)
	s.event(targetWD, syscall.IN_CREATE|syscall.IN_ISDIR, "sub")

	s.mu.Lock()
	_, watchedSub := s.dirs[sub]
	s.mu.Unlock()
	if !watchedSub {
		t.Fatal("subdirectory inside watched target was not added")
	}
}

func TestInotifyWatchTreesErrorsAndRollback(t *testing.T) {
	base := t.TempDir()
	s, _ := newMockInotify(true, nil)

	// Missing root must return an error wrapping ENOENT / os.ErrNotExist.
	missing := filepath.Join(base, "does-not-exist")
	err := s.watchTrees([]string{missing}, 100)
	if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("missing root error = %v, want ENOENT", err)
	}

	// Regular file root must return an error wrapping ENOTDIR.
	file := filepath.Join(base, "file.txt")
	write(t, file, "hi")
	err = s.watchTrees([]string{file}, 100)
	if !errors.Is(err, syscall.ENOTDIR) {
		t.Fatalf("file root error = %v, want ENOTDIR", err)
	}

	// Explicit symlink root is followed and its subtree is watched.
	realRoot := filepath.Join(base, "real")
	realSub := filepath.Join(realRoot, "sub")
	mkdir(t, realSub)
	linkRoot := filepath.Join(base, "link")
	if err := os.Symlink(realRoot, linkRoot); err != nil {
		t.Fatal(err)
	}
	if err := s.watchTrees([]string{linkRoot}, 100); err != nil {
		t.Fatalf("symlink root watchTrees failed: %v", err)
	}
	s.mu.Lock()
	_, hasLink := s.dirs[linkRoot]
	_, hasLinkSub := s.dirs[filepath.Join(linkRoot, "sub")]
	s.mu.Unlock()
	if !hasLink || !hasLinkSub {
		t.Fatalf("symlink root watches missing: root=%v sub=%v", hasLink, hasLinkSub)
	}

	// Exceeding maxDirs must return errTooManyDirs and roll back newly added watches.
	big := filepath.Join(base, "big")
	mkdir(t, filepath.Join(big, "a"))
	mkdir(t, filepath.Join(big, "b"))
	mkdir(t, filepath.Join(big, "c"))
	s2, removed := newMockInotify(true, nil)
	err = s2.watchTrees([]string{big}, 2)
	if !errors.Is(err, errTooManyDirs) {
		t.Fatalf("maxDirs error = %v, want %v", err, errTooManyDirs)
	}
	s2.mu.Lock()
	remaining := len(s2.dirs)
	s2.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("rollback left %d watched dirs, want 0", remaining)
	}
	if len(*removed) == 0 {
		t.Fatal("rollback did not call rmWatch for added watches")
	}
}

func TestInotifyMultiAliasWD(t *testing.T) {
	base := t.TempDir()
	realDir := filepath.Join(base, "real")
	mkdir(t, realDir)
	linkDir := filepath.Join(base, "link")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatal(err)
	}

	s, removed := newMockInotify(false, nil)
	if err := s.watch([]string{realDir, linkDir}); err != nil {
		t.Fatal(err)
	}

	wd := s.dirs[realDir]
	if s.dirs[linkDir] != wd {
		t.Fatalf("aliases got different WDs: real=%d link=%d", wd, s.dirs[linkDir])
	}

	// An event on the shared WD must be delivered under both aliases.
	s.event(wd, syscall.IN_MODIFY, "a.go")
	paths, _, err := s.take()
	if err != nil {
		t.Fatal(err)
	}
	want := []string{filepath.Join(realDir, "a.go"), filepath.Join(linkDir, "a.go")}
	slices.Sort(paths)
	slices.Sort(want)
	if !slices.Equal(paths, want) {
		t.Fatalf("multi-alias paths = %v, want %v", paths, want)
	}

	// Removing one alias must keep the kernel watch alive for the other.
	if err := s.watch([]string{realDir}); err != nil {
		t.Fatal(err)
	}
	if len(*removed) != 0 {
		t.Fatalf("rmWatch called while alias still active: %v", *removed)
	}
	s.event(wd, syscall.IN_MODIFY, "b.go")
	paths, _, err = s.take()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(paths, []string{filepath.Join(realDir, "b.go")}) {
		t.Fatalf("remaining alias paths = %v, want [%s]", paths, filepath.Join(realDir, "b.go"))
	}
}
