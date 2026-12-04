package fswatch

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestReconcileStatBeforeReadDir(t *testing.T) {
	dir := t.TempDir()
	sub := filepath.Join(dir, "sub")
	mkfiles(t, dir, map[string]string{"sub/a.txt": "a"})
	// Backdate sub so creating late.txt strictly advances sub's mtime even on
	// Windows' ~15.6ms coarse filesystem clock.
	past := time.Now().Add(-2 * time.Second)
	if err := os.Chtimes(sub, past, past); err != nil {
		t.Fatal(err)
	}

	late := filepath.Join(sub, "late.txt")
	var injected atomic.Bool
	w := New(Options{
		NoNotify:  true,
		Recursive: true,
		Ignore: IgnoreFunc(func(p string, isDir bool) bool {
			// Inject a new file right after ReadDir(sub) has returned its entries
			// (during filtering of a.txt), before reconcile finishes statting sub.
			if p == filepath.Join(sub, "a.txt") && injected.CompareAndSwap(false, true) {
				touch(t, late, "late")
			}
			return false
		}),
	})
	w.Add(dir)
	if !injected.Load() {
		t.Fatal("test hook did not fire")
	}

	// Because reconcile statted sub BEFORE ReadDir(sub), sub's mtime moved
	// when late.txt was created, so the very next Sync must discover late.txt.
	got := mustSync(t, w).Changes
	if !slices.Contains(got, ev(Create, late)) {
		t.Fatalf("Sync after mid-reconcile create = %v, want Create(%s)", got, late)
	}
}

func TestSteadyCancelRollbackPreservesSums(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a.txt")
	b := filepath.Join(dir, "b.txt")
	touch(t, a, "v1")
	touch(t, b, "same")

	var sumCalls atomic.Int32
	blockA := make(chan struct{})
	releaseA := make(chan struct{})
	var blockOnce sync.Once
	w := New(Options{
		NoNotify: true,
		Steady:   500 * time.Millisecond,
		Content: Content{
			Match: func(string) bool { return true },
			Sum: func(path string, data []byte) string {
				sumCalls.Add(1)
				if path == a && string(data) == "v2" {
					blockOnce.Do(func() {
						close(blockA)
						<-releaseA
					})
				}
				// Treat "same" and "same " as semantically equal.
				return strings.TrimSpace(string(data))
			},
		},
	})
	w.Add(a, b)
	w.waitBG()

	touch(t, a, "v2")
	touch(t, b, "same ")

	ctx, cancel := context.WithCancel(context.Background())
	syncDone := make(chan error, 1)
	go func() {
		_, err := w.Sync(ctx)
		syncDone <- err
	}()
	// Wait until steady is blocked inside Sum(a), then cancel before b is looked at.
	select {
	case <-blockA:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Sum(a)")
	}
	cancel()
	close(releaseA)
	if err := <-syncDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Sync err = %v, want context.Canceled", err)
	}

	// Follow-up Sync must still see b with Same=true (its w.sums entry must not have been wiped).
	got := mustSync(t, w).Changes
	var foundB *Event
	for i := range got {
		if got[i].Path == b {
			foundB = &got[i]
		}
	}
	if foundB == nil {
		t.Fatalf("follow-up Sync = %v, missing event for b", got)
	}
	if foundB.Op != Write || !foundB.Same {
		t.Fatalf("event for b = %+v, want Write with Same=true", *foundB)
	}
}

func TestServeRunCtxCancelRetriesIdle(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a.txt")
	touch(t, a, "v1")

	src := newFakeSource()
	w := New(Options{Settle: Disabled, Sweep: Disabled, Steady: Disabled})
	withFake(w, src)
	w.Add(a)

	runCtx, cancelRun := context.WithCancel(context.Background())
	out := make(chan Batch, 4)
	ready := w.Ready()
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		w.Run(runCtx, out)
	}()
	<-ready

	touch(t, a, "v2")
	// Cancel runCtx concurrently with Sync; Sync must never return empty (Batch{}, nil).
	cancelRun()
	b, err := w.Sync(context.Background())
	if err != nil {
		t.Fatalf("Sync err = %v", err)
	}
	<-runDone

	// Drain anything Run might have sent before exit and combine with Sync's batch.
	for {
		select {
		case ob := <-out:
			b.merge(ob)
		default:
			goto done
		}
	}
done:
	if !slices.Contains(b.Changes, ev(Write, a)) {
		t.Fatalf("combined changes = %v, want Write(%s)", b.Changes, a)
	}
}

func TestOnReadyAndEarlyExit(t *testing.T) {
	t.Run("watcher", func(t *testing.T) {
		var called atomic.Int32
		w := New(Options{
			NoNotify: true,
			OnReady:  func() { called.Add(1) },
		})
		canceled, cancel := context.WithCancel(context.Background())
		cancel()
		w.Run(canceled, make(chan Batch))
		if called.Load() != 0 {
			t.Fatalf("OnReady called %d times on canceled ctx, want 0", called.Load())
		}

		ctx, cancel2 := context.WithCancel(context.Background())
		ready := w.Ready()
		done := make(chan struct{})
		go func() {
			defer close(done)
			w.Run(ctx, make(chan Batch))
		}()
		<-ready
		cancel2()
		<-done
		if called.Load() != 1 {
			t.Fatalf("OnReady called %d times on normal Run, want 1", called.Load())
		}
	})

	t.Run("tree", func(t *testing.T) {
		var called atomic.Int32
		tree := NewTree(TreeOptions{
			OnReady: func() { called.Add(1) },
		})
		tree.newSource = func(bool, func(string) bool) (source, error) {
			return nil, errors.New("boom")
		}
		if err := tree.Run(context.Background(), make(chan TreeBatch)); !errors.Is(err, ErrUnwatched) {
			t.Fatalf("Run err = %v, want ErrUnwatched", err)
		}
		if called.Load() != 0 {
			t.Fatalf("Tree OnReady called %d times on ErrUnwatched, want 0", called.Load())
		}

		src := newFakeSource()
		tree.newSource = func(bool, func(string) bool) (source, error) { return src, nil }
		ctx, cancel := context.WithCancel(context.Background())
		ready := tree.Ready()
		done := make(chan error, 1)
		go func() { done <- tree.Run(ctx, make(chan TreeBatch)) }()
		<-ready
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Run err = %v", err)
		}
		if called.Load() != 1 {
			t.Fatalf("Tree OnReady called %d times, want 1", called.Load())
		}
	})
}

func TestStatEACCESPreservesStamp(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("chmod 0000 is not enforced on windows or as root")
	}
	dir := t.TempDir()
	sub := filepath.Join(dir, "sub")
	mkfiles(t, dir, map[string]string{"sub/a.txt": "hello"})

	w := New(Options{NoNotify: true, Recursive: true})
	w.Add(dir)

	// Remove search permission (0000): syscall.Stat(sub/a.txt) returns EACCES.
	if err := os.Chmod(sub, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(sub, 0o755) })

	if got := mustSync(t, w).Changes; len(got) != 0 {
		t.Fatalf("chmod 0000 emitted false events: %v", got)
	}
	if err := os.Chmod(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	if got := mustSync(t, w).Changes; len(got) != 0 {
		t.Fatalf("restoring chmod 0755 emitted false events: %v", got)
	}
}

func TestContentMaxSizeSkipsLargeFile(t *testing.T) {
	dir := t.TempDir()
	small := filepath.Join(dir, "small.txt")
	large := filepath.Join(dir, "large.txt")
	touch(t, small, "abc")
	touch(t, large, strings.Repeat("x", 1024))

	var summed []string
	var mu sync.Mutex
	w := New(Options{
		NoNotify: true,
		Steady:   Disabled,
		Content: Content{
			MaxSize: 100,
			Match:   func(string) bool { return true },
			Sum: func(path string, data []byte) string {
				mu.Lock()
				summed = append(summed, filepath.Base(path))
				mu.Unlock()
				return string(data)
			},
		},
	})
	w.Add(small, large)
	w.waitBG()

	touch(t, small, "abc")
	touch(t, large, strings.Repeat("x", 1024))
	got := mustSync(t, w).Changes
	if len(got) != 2 {
		t.Fatalf("changes = %v, want 2 events", got)
	}
	for _, e := range got {
		if e.Path == small && !e.Same {
			t.Errorf("small file Same = false, want true")
		}
		if e.Path == large && e.Same {
			t.Errorf("large file (> MaxSize) Same = true, want false")
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if slices.Contains(summed, "large.txt") {
		t.Fatalf("Content.Sum was called on file exceeding MaxSize: %v", summed)
	}
}

func TestFingerprintCancelAndClose(t *testing.T) {
	dir := t.TempDir()
	files := map[string]string{}
	for i := range 20 {
		files[fmt.Sprintf("f%02d.txt", i)] = "data"
	}
	mkfiles(t, dir, files)

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	var count atomic.Int32
	w := New(Options{
		NoNotify:  true,
		Recursive: true,
		Content: Content{
			Match: func(string) bool { return true },
			Sum: func(_ string, data []byte) string {
				count.Add(1)
				once.Do(func() {
					close(entered)
					<-release
				})
				return string(data)
			},
		},
	})
	w.Add(dir)
	<-entered

	closed := make(chan struct{})
	go func() {
		w.Close()
		close(closed)
	}()
	close(release)
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("Close() did not return promptly")
	}
	if n := count.Load(); n >= 20 {
		t.Logf("note: %d files hashed before cancel took effect", n)
	}
}

func TestTreeOnSettleSkipsAlreadyPendingRoot(t *testing.T) {
	var calls atomic.Int32
	src := newFakeSource()
	tree := NewTree(TreeOptions{
		Settle: Disabled,
		Ignore: IgnoreFunc(func(string, bool) bool {
			calls.Add(1)
			return false
		}),
	})
	tree.newSource = func(bool, func(string) bool) (source, error) { return src, nil }
	root := filepath.FromSlash("/work")
	tree.Add(root)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out := make(chan TreeBatch, 4)
	ready := tree.Ready()
	done := make(chan error, 1)
	go func() { done <- tree.Run(ctx, out) }()
	<-ready

	paths := make([]string, 200)
	for i := range paths {
		paths[i] = filepath.Join(root, fmt.Sprintf("f%d.go", i))
	}
	src.pushBatch(paths)
	b := <-out
	if !slices.Equal(b.Dirs, []string{root}) {
		t.Fatalf("Dirs = %v, want [%s]", b.Dirs, root)
	}
	// Only the first path should have been passed to Ignore; the remaining 199
	// must be skipped because root was already pending.
	if got := calls.Load(); got != 1 {
		t.Fatalf("Ignorer called %d times for 200 paths under 1 root, want 1", got)
	}
	cancel()
	<-done
}

func TestTreeSelfIgnoredGitIgnoreResets(t *testing.T) {
	root := t.TempDir()
	initGitRepo(t, root)
	mkfiles(t, root, map[string]string{
		".gitignore": ".gitignore\n*.tmp\n",
		"x.tmp":      "tmp",
	})
	ig := mustNewIgnore(t, IgnoreOptions{Defaults: true, Git: true})
	tree := NewTree(TreeOptions{Ignore: ig})
	gi := filepath.Join(root, ".gitignore")
	if !tree.gitIgnoreAffects(ig, []string{root}, gi) {
		t.Fatal("gitIgnoreAffects returned false for self-ignored .gitignore")
	}
}

func TestTreeSymlinkIntermediatePassesIsDirFalse(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks may require privileges on windows")
	}
	root := t.TempDir()
	target := t.TempDir()
	link := filepath.Join(root, "ext")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	type call struct {
		path  string
		isDir bool
	}
	var got []call
	tree := NewTree(TreeOptions{
		Ignore: IgnoreFunc(func(p string, isDir bool) bool {
			got = append(got, call{p, isDir})
			return false
		}),
	})
	p := filepath.Join(link, "sub", "file.go")
	if r, ok := tree.rootOf([]string{root}, p); !ok || r != root {
		t.Fatalf("rootOf = (%q, %v), want (%q, true)", r, ok, root)
	}
	if len(got) < 1 || got[0].path != link || got[0].isDir {
		t.Fatalf("first intermediate call = %+v, want {path:%s isDir:false}", got, link)
	}
}

func bumpDirMtime(t *testing.T, dir string) {
	t.Helper()
	fi, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	next := fi.ModTime().Add(time.Second)
	if err := os.Chtimes(dir, next, next); err != nil {
		t.Fatal(err)
	}
}

func TestRelistDirsIncrementalRegularFiles(t *testing.T) {
	dir := t.TempDir()
	mkfiles(t, dir, map[string]string{"a.txt": "a", "b.txt": "b"})
	w := New(Options{NoNotify: true, Recursive: true})
	w.Add(dir)

	c := filepath.Join(dir, "c.txt")
	touch(t, c, "c")
	remove(t, filepath.Join(dir, "a.txt"))
	bumpDirMtime(t, dir)
	got := mustSync(t, w).Changes
	want := []Event{ev(Remove, filepath.Join(dir, "a.txt")), ev(Create, c)}
	sortEvents(want)
	if !slices.Equal(got, want) {
		t.Fatalf("incremental relist changes = %v, want %v", got, want)
	}

	// Adding a subdirectory must still fall back to full reconcile and discover children.
	mkfiles(t, dir, map[string]string{"sub/d.txt": "d"})
	bumpDirMtime(t, dir)
	got2 := mustSync(t, w).Changes
	if !slices.Contains(got2, Event{Path: filepath.Join(dir, "sub"), Op: Create, Dir: true}) ||
		!slices.Contains(got2, ev(Create, filepath.Join(dir, "sub", "d.txt"))) {
		t.Fatalf("subdir creation changes = %v, want sub + sub/d.txt", got2)
	}
}

func TestHintScanOnLargeTree(t *testing.T) {
	dir := t.TempDir()
	files := map[string]string{}
	for i := range 20 {
		files[fmt.Sprintf("f%02d.txt", i)] = "v1"
	}
	mkfiles(t, dir, files)

	src := newFakeSource()
	w := New(Options{Recursive: true, Settle: Disabled, Sweep: time.Hour, Steady: Disabled})
	w.hintScanThreshold = 5
	withFake(w, src)
	w.Add(dir)

	out := start(t, w)
	<-src.dirs

	// Modify f03 and only notify f03: hint scan must report f03 cleanly.
	f03 := filepath.Join(dir, "f03.txt")
	touch(t, f03, "v2")
	src.push(f03)
	expect(t, out, "hint scan detects notified write", ev(Write, f03))

	// Create a new file and notify its path: hint scan relists parent and reports Create.
	fNew := filepath.Join(dir, "new.txt")
	touch(t, fNew, "new")
	src.push(fNew)
	expect(t, out, "hint scan detects notified create", ev(Create, fNew))
}

func TestOutboxBackpressureMapPromotion(t *testing.T) {
	w := New(Options{NoNotify: true})
	t0 := time.Now()
	for i := range 500 {
		p := fmt.Sprintf("/p/%04d", i)
		w.mergeOutbox(Batch{
			Changes: []Event{{Path: p, Op: Create}},
			At:      t0.Add(time.Duration(i) * time.Millisecond),
		})
	}
	// Cancel even indices (Create + Remove -> nothing).
	for i := 0; i < 500; i += 2 {
		p := fmt.Sprintf("/p/%04d", i)
		w.mergeOutbox(Batch{
			Changes: []Event{{Path: p, Op: Remove}},
			At:      t0.Add(time.Second),
		})
	}
	b := w.takeOutbox()
	if len(b.Changes) != 250 {
		t.Fatalf("len(Changes) = %d, want 250", len(b.Changes))
	}
	if !b.At.Equal(t0) {
		t.Fatalf("At = %v, want earliest %v", b.At, t0)
	}
	if !isStrictlySortedEvents(b.Changes) {
		t.Fatal("outbox changes not strictly sorted")
	}
	if _, ok := w.peekOutbox(); ok {
		t.Fatal("outbox not empty after takeOutbox")
	}
}

func TestNewV05APIs(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a.txt")
	b := filepath.Join(dir, "b.txt")
	touch(t, a, "a")

	// IgnoreOptions.Extra preserves *Ignore capabilities.
	ig := mustNewIgnore(t, IgnoreOptions{
		Defaults: true,
		Extra: IgnoreFunc(func(p string, isDir bool) bool {
			return filepath.Base(p) == "skip.me"
		}),
	})
	if !ig.Ignore(filepath.Join(dir, "skip.me"), false) {
		t.Fatal("IgnoreOptions.Extra did not filter skip.me")
	}
	if ig.Ignore(a, false) {
		t.Fatal("IgnoreOptions.Extra wrongly filtered a.txt")
	}

	// Watcher Roots, Stats, Batches, and typed-nil Ignore normalization.
	var nilIg *Ignore
	w := New(Options{NoNotify: true, Poll: 20 * time.Millisecond, Ignore: nilIg})
	if w.o.Ignore != nil {
		t.Fatal("typed-nil (*Ignore)(nil) was not normalized to nil")
	}
	w.Add(b, a)
	if got := w.Roots(); !slices.Equal(got, []string{a, b}) {
		t.Fatalf("Watcher.Roots() = %v, want [%s %s]", got, a, b)
	}
	if st := w.Stats(); st.Mode != "idle" || st.Roots != 2 {
		t.Fatalf("idle Stats = %+v", st)
	}

	// Batches iterator stops cleanly on break.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		time.Sleep(50 * time.Millisecond)
		touch(t, a, "a2")
	}()
	var gotBatch Batch
	for batch := range w.Batches(ctx) {
		gotBatch = batch
		break
	}
	if !slices.Contains(gotBatch.Changes, ev(Write, a)) {
		t.Fatalf("Batches yielded %v, want Write(%s)", gotBatch.Changes, a)
	}

	// Tree.Set returns newly added roots and Tree.Roots() returns sorted copy.
	d1, d2 := t.TempDir(), t.TempDir()
	tree := NewTree(TreeOptions{Settle: Disabled})
	if added := tree.Set([]string{d2, d1}); len(added) != 2 {
		t.Fatalf("first Tree.Set added = %v, want 2", added)
	}
	if added := tree.Set([]string{d1}); len(added) != 0 {
		t.Fatalf("narrowing Tree.Set added = %v, want 0", added)
	}
	if roots := tree.Roots(); !slices.Equal(roots, []string{d1}) {
		t.Fatalf("Tree.Roots() = %v, want [%s]", roots, d1)
	}

	// Directory replaced by a file emits Create{Dir: false}.
	swap := filepath.Join(dir, "swap")
	mkdir(t, swap)
	w2 := New(Options{NoNotify: true, Recursive: true, Steady: Disabled})
	w2.Add(dir)
	remove(t, swap)
	touch(t, swap, "now a file")
	ch := mustSync(t, w2).Changes
	if !slices.Contains(ch, Event{Path: swap, Op: Create, Dir: false}) {
		t.Fatalf("dir->file replacement = %v, want Create{Dir:false}", ch)
	}
}

func TestParentOfDotDot(t *testing.T) {
	if got := parentOf(".."); got != filepath.Join("..", "..") {
		t.Errorf("parentOf(..) = %q, want ../..", got)
	}
	if got := parentOf(filepath.Join("..", "..")); got != filepath.Join("..", "..", "..") {
		t.Errorf("parentOf(../..) = %q, want ../../..", got)
	}
	if got := parentOf(filepath.Join("..", "a")); got != ".." {
		t.Errorf("parentOf(../a) = %q, want ..", got)
	}
}

func TestDarwinCaseMismatchAndSiblingIsolation(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("macOS FSEvents specific")
	}
	base := t.TempDir()
	proj := filepath.Join(base, "Project")
	sibling := filepath.Join(base, "Sibling", "deep")
	mkdir(t, proj)
	mkdir(t, sibling)

	// Verify case-insensitive volume before testing case mismatch.
	lowerProj := filepath.Join(base, "project")
	if _, err := os.Stat(lowerProj); err != nil {
		t.Skip("filesystem is case-sensitive")
	}

	// 1. Directory root with mismatched casing receives live notifications with Sweep: Disabled.
	w := New(Options{Recursive: true, Settle: 10 * time.Millisecond, Sweep: Disabled, Steady: Disabled})
	w.Add(lowerProj)
	out := start(t, w)
	f := filepath.Join(lowerProj, "hello.txt")
	touch(t, filepath.Join(proj, "hello.txt"), "hi")
	expect(t, out, "case-mismatched dir root create", ev(Create, f))

	// 2. File root with mismatched casing receives live notifications with Sweep: Disabled.
	realFile := filepath.Join(proj, "Config.toml")
	touch(t, realFile, "v1")
	upperFile := filepath.Join(proj, "CONFIG.TOML")
	w2 := New(Options{Settle: 10 * time.Millisecond, Sweep: Disabled, Steady: Disabled})
	w2.Add(upperFile)
	out2 := start(t, w2)
	touch(t, realFile, "v2")
	expect(t, out2, "case-mismatched file root write", ev(Write, upperFile))
}
