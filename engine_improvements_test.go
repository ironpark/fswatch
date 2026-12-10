package fswatch

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

// --- Tree.Batches ---

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func TestTreeBatchesEarlyBreak(t *testing.T) {
	dir := t.TempDir()
	src := newFakeSource()
	tree := NewTree(TreeOptions{Settle: Disabled})
	tree.newSource = func(bool, func(string) bool) (source, error) { return src, nil }
	tree.Add(dir)

	batches, errFn := tree.Batches(context.Background())
	go func() {
		<-src.dirs // the first watch: Run is ready
		src.push(filepath.Join(dir, "a.go"))
	}()
	var got []TreeBatch
	for b := range batches {
		got = append(got, b)
		break
	}
	// The range statement completes only once Run has returned: the
	// source is closed, and another Run may start at once.
	if !isClosed(src.closed) {
		t.Fatal("source not closed when the loop broke off")
	}
	if len(got) != 1 || len(got[0].Dirs) != 1 || got[0].Dirs[0] != dir {
		t.Fatalf("batches = %+v, want one naming %s", got, dir)
	}
	if err := errFn(); err != nil {
		t.Fatalf("errFn() = %v after break, want nil", err)
	}
	if !tree.run.TryLock() {
		t.Fatal("Tree.Run still holds its lock after the loop broke off")
	}
	tree.run.Unlock()
}

func TestTreeBatchesErrUnwatched(t *testing.T) {
	t.Run("open fails", func(t *testing.T) {
		tree := NewTree(TreeOptions{})
		tree.newSource = func(bool, func(string) bool) (source, error) {
			return nil, errors.New("no notifications here")
		}
		tree.Add(t.TempDir())
		batches, errFn := tree.Batches(context.Background())
		if errFn() != nil {
			t.Fatal("errFn() before ranging must be nil")
		}
		for b := range batches {
			t.Fatalf("unexpected batch %+v", b)
		}
		if err := errFn(); !errors.Is(err, ErrUnwatched) {
			t.Fatalf("errFn() = %v, want ErrUnwatched", err)
		}
	})

	t.Run("source fails while running", func(t *testing.T) {
		dir := t.TempDir()
		src := newFakeSource()
		tree := NewTree(TreeOptions{Settle: Disabled})
		tree.newSource = func(bool, func(string) bool) (source, error) { return src, nil }
		tree.Add(dir)
		batches, errFn := tree.Batches(context.Background())
		go func() {
			<-src.dirs
			src.fail(errors.New("out of watches"))
		}()
		done := make(chan struct{})
		go func() {
			defer close(done)
			for b := range batches {
				t.Errorf("unexpected batch %+v", b)
			}
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("Batches did not end after the source failed")
		}
		if err := errFn(); !errors.Is(err, ErrUnwatched) {
			t.Fatalf("errFn() = %v, want ErrUnwatched", err)
		}
		if !isClosed(src.closed) {
			t.Fatal("source not closed after Run failed")
		}
	})
}

func TestTreeBatchesContextCancel(t *testing.T) {
	src := newFakeSource()
	tree := NewTree(TreeOptions{})
	tree.newSource = func(bool, func(string) bool) (source, error) { return src, nil }
	tree.Add(t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	batches, errFn := tree.Batches(ctx)
	go func() {
		<-src.dirs
		cancel()
	}()
	for b := range batches {
		t.Fatalf("unexpected batch %+v", b)
	}
	if err := errFn(); err != nil {
		t.Fatalf("errFn() = %v after cancel, want nil", err)
	}
	if !isClosed(src.closed) {
		t.Fatal("source not closed after cancel")
	}
}

// --- adaptive Poll / Sweep ---

func TestAdaptiveInterval(t *testing.T) {
	cases := []struct {
		base, last, want time.Duration
	}{
		{DefaultPoll, 0, DefaultPoll},
		{DefaultPoll, DefaultPoll / 4, DefaultPoll},
		{DefaultPoll, 100 * time.Millisecond, 400 * time.Millisecond},
		{DefaultSweep, time.Second, 4 * time.Second},
		{DefaultSweep, 20 * time.Second, MaxAdaptiveInterval},
		{DefaultPoll, time.Minute, MaxAdaptiveInterval},
	}
	for _, c := range cases {
		if got := adaptiveInterval(c.base, c.last); got != c.want {
			t.Errorf("adaptiveInterval(%s, %s) = %s, want %s", c.base, c.last, got, c.want)
		}
	}
}

func TestOptionsDefaultsExplicitFlags(t *testing.T) {
	var o Options
	o.defaults()
	if o.explicitPoll || o.explicitSweep || o.Poll != DefaultPoll || o.Sweep != DefaultSweep {
		t.Fatalf("zero Options: %+v", o)
	}
	o = Options{Poll: time.Second, Sweep: Disabled}
	o.defaults()
	if !o.explicitPoll || !o.explicitSweep || o.Poll != time.Second || o.Sweep != Disabled {
		t.Fatalf("explicit Options: %+v", o)
	}
}

func TestAdaptTickRespectsExplicit(t *testing.T) {
	adapted := func(opts Options, last time.Duration) time.Duration {
		opts.NoNotify = true
		w := New(opts)
		l := &runLoop{w: w}
		l.setTick(w.o.Poll)
		defer l.tick.Stop()
		w.mu.Lock()
		w.lastScan = last
		w.mu.Unlock()
		l.adaptTick()
		return l.tickEvery
	}
	if got := adapted(Options{}, time.Second); got != 4*time.Second {
		t.Errorf("default Poll after a 1s scan: every %s, want 4s", got)
	}
	if got := adapted(Options{}, time.Millisecond); got != DefaultPoll {
		t.Errorf("default Poll after a quick scan: every %s, want %s", got, DefaultPoll)
	}
	if got := adapted(Options{Poll: 40 * time.Millisecond}, time.Second); got != 40*time.Millisecond {
		t.Errorf("explicit Poll after a 1s scan: every %s, want it kept at 40ms", got)
	}

	// Sweep, while notified, adapts the same way unless given.
	w := New(Options{})
	l := &runLoop{w: w, src: newFakeSource()}
	l.setTick(w.o.Sweep)
	defer l.tick.Stop()
	w.lastScan = 3 * time.Second
	l.adaptTick()
	if l.tickEvery != 12*time.Second {
		t.Errorf("default Sweep after a 3s scan: every %s, want 12s", l.tickEvery)
	}
	w.lastScan = time.Millisecond
	l.adaptTick()
	if l.tickEvery != DefaultSweep {
		t.Errorf("default Sweep after a quick scan: every %s, want %s", l.tickEvery, DefaultSweep)
	}
}

// --- recovering notifications after falling back to polling ---

// failingWatchSource fails every watch, as a source out of watches does.
type failingWatchSource struct{ *fakeSource }

func (f failingWatchSource) watch([]string) error { return errors.New("out of watches") }

func TestWatcherRecoversNotifyAfterFallback(t *testing.T) {
	dir := t.TempDir()
	first := newFakeSource()
	second := newFakeSource()
	var opens atomic.Int32
	w := New(Options{
		Poll:   time.Hour, // only the recovered source can tell of changes
		Sweep:  time.Hour,
		Logf:   t.Logf,
		Tracef: t.Logf,
	})
	w.recoverBase = 20 * time.Millisecond
	w.newSource = func(bool, func(string) bool) (source, error) {
		switch opens.Add(1) {
		case 1:
			return first, nil
		case 2:
			return nil, errors.New("still broken") // backs off and tries again
		case 3:
			return failingWatchSource{newFakeSource()}, nil // opens, cannot watch
		default:
			return second, nil
		}
	}
	w.Add(dir)
	out := start(t, w)
	<-first.dirs

	first.fail(errors.New("queue overflow"))
	waitUntil(t, 5*time.Second, "fallback to polling", func() bool {
		return isClosed(first.closed)
	})
	<-second.dirs // the set watched on the recovered source
	waitUntil(t, 5*time.Second, "recovery", func() bool {
		st := w.Stats()
		return st.Mode == "notify" && st.FallbackErr == nil
	})
	if n := opens.Load(); n != 4 {
		t.Fatalf("source opened %d times, want 4", n)
	}

	x := filepath.Join(dir, "x")
	touch(t, x, "hi")
	second.push(x)
	expect(t, out, "change told by the recovered source", ev(Create, x))
}

func TestWatcherRecoversWhenFirstOpenFails(t *testing.T) {
	dir := t.TempDir()
	src := newFakeSource()
	var opens atomic.Int32
	w := New(Options{Poll: time.Hour, Sweep: Disabled, Logf: t.Logf})
	w.recoverBase = 10 * time.Millisecond
	w.newSource = func(bool, func(string) bool) (source, error) {
		if opens.Add(1) == 1 {
			return nil, errors.New("no notifications yet")
		}
		return src, nil
	}
	w.Add(dir)
	out := start(t, w)
	<-src.dirs
	waitUntil(t, 5*time.Second, "recovery", func() bool {
		st := w.Stats()
		return st.Mode == "notify" && st.FallbackErr == nil
	})

	x := filepath.Join(dir, "x")
	touch(t, x, "hi")
	src.push(x)
	expect(t, out, "change told by the recovered source", ev(Create, x))
}

func TestWatcherNoNotifyNeverRecovers(t *testing.T) {
	var opens atomic.Int32
	w := New(Options{NoNotify: true, Poll: 20 * time.Millisecond})
	w.recoverBase = time.Millisecond
	w.newSource = func(bool, func(string) bool) (source, error) {
		opens.Add(1)
		return newFakeSource(), nil
	}
	w.Add(t.TempDir())
	start(t, w)
	time.Sleep(100 * time.Millisecond)
	if n := opens.Load(); n != 0 {
		t.Fatalf("NoNotify opened the system's source %d times", n)
	}
	if m := w.Stats().Mode; m != "poll" {
		t.Fatalf("mode = %q, want poll", m)
	}
}

// --- inode in stamps ---

func TestStampSize(t *testing.T) {
	if unsafe.Sizeof(uintptr(0)) == 8 {
		if n := unsafe.Sizeof(stamp{}); n != 32 {
			t.Fatalf("sizeof(stamp) = %d, want 32", n)
		}
	}
}

func TestRenameOverSameSizeAndMtime(t *testing.T) {
	switch runtime.GOOS {
	case "darwin", "linux", "freebsd":
	default:
		t.Skip("stamps carry inode numbers only on darwin, linux and freebsd")
	}
	forBoth(t, func(t *testing.T, poll bool) {
		dir := t.TempDir()
		staging := t.TempDir() // same file system, outside the watched set
		f := filepath.Join(dir, "f")
		mtime := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
		write(t, f, "aaaa")
		if err := os.Chtimes(f, mtime, mtime); err != nil {
			t.Fatal(err)
		}

		w := New(testOptions(t, poll))
		w.Add(dir)
		out := start(t, w)

		// cp -p / rsync -t / tar: a file of the same size and time
		// renamed over the old one.
		tmp := filepath.Join(staging, "f.tmp")
		write(t, tmp, "bbbb")
		if err := os.Chtimes(tmp, mtime, mtime); err != nil {
			t.Fatal(err)
		}
		rename(t, tmp, f)
		if fi, err := os.Stat(f); err != nil || fi.Size() != 4 || !fi.ModTime().Equal(mtime) {
			t.Fatalf("replacement stat = %v, %v", fi, err)
		}
		expect(t, out, "rename over with the same size and time", ev(Write, f))

		// A chmod changes neither content, size, time nor inode.
		if err := os.Chmod(f, 0o600); err != nil {
			t.Fatal(err)
		}
		none(t, out, "chmod")
	})
}

// --- fixed-pattern path filter in the source callback ---

func TestFixedPatternFilter(t *testing.T) {
	ig, err := NewIgnore(IgnoreOptions{Patterns: []string{"node_modules", "*.tmp"}})
	if err != nil {
		t.Fatal(err)
	}
	base := filepath.Join(string(filepath.Separator), "w")
	root := filepath.Join(base, "proj")
	nmRoot := filepath.Join(base, "other", "node_modules") // a root named as a pattern
	nested := filepath.Join(root, "node_modules", "keep")  // a root inside an ignored dir
	var rs rootSnapshot
	filter := fixedPatternFilter(ig, &rs)
	if filter == nil {
		t.Fatal("no filter for an Ignore with patterns")
	}
	if filter(filepath.Join(root, "node_modules", "x.js")) {
		t.Fatal("filtered before any roots were known")
	}
	rs.store([]string{root, nmRoot, nested})

	cases := []struct {
		path string
		drop bool
	}{
		{root, false},
		{nmRoot, false}, // a root itself, though its name matches
		{filepath.Join(nmRoot, "src", "a.go"), false},
		{nested, false},
		{filepath.Join(nested, "a.js"), false},
		{filepath.Join(root, "node_modules"), false}, // holds the nested root
		{filepath.Join(root, "node_modules", "dep", "index.js"), true},
		{filepath.Join(root, "src", "node_modules", "x"), true},
		{filepath.Join(root, "src", "a.tmp"), true},
		{filepath.Join(root, "src", "a.go"), false},
		{filepath.Join(base, "elsewhere", "node_modules", "x"), false}, // below no root
		{filepath.Join(root, "x", "..", "node_modules", "dep"), true},  // cleaned first
	}
	for _, c := range cases {
		if got := filter(c.path); got != c.drop {
			t.Errorf("filter(%q) = %v, want %v", c.path, got, c.drop)
		}
	}

	if fixedPatternFilter(nil, &rs) != nil {
		t.Error("filter for a nil Ignore")
	}
	empty, _ := NewIgnore(IgnoreOptions{Dirs: []string{root}})
	if fixedPatternFilter(empty, &rs) != nil {
		t.Error("filter for an Ignore without patterns")
	}
}

// filterSource is a fake source that takes a path filter and applies it
// on push, as the macOS and Windows callbacks do.
type filterSource struct {
	*fakeSource
	mu     sync.Mutex
	filter func(string) bool
	set    chan struct{}
}

func newFilterSource() *filterSource {
	return &filterSource{fakeSource: newFakeSource(), set: make(chan struct{}, 1)}
}

func (f *filterSource) setPathFilter(fn func(string) bool) {
	f.mu.Lock()
	f.filter = fn
	f.mu.Unlock()
	select {
	case f.set <- struct{}{}:
	default:
	}
}

func (f *filterSource) pathFilter() func(string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.filter
}

func (f *filterSource) pushAll(paths []string) {
	fn := f.pathFilter()
	for _, p := range paths {
		if fn != nil && fn(p) {
			continue
		}
		f.push(p)
	}
}

func TestWatcherInjectsPathFilter(t *testing.T) {
	ig, err := NewIgnore(IgnoreOptions{Patterns: []string{"node_modules"}})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	mkdir(t, filepath.Join(dir, "node_modules"))
	mkdir(t, filepath.Join(dir, "src"))
	src := newFilterSource()
	opts := testOptions(t, false)
	opts.Recursive = true
	opts.Ignore = ig
	opts.Tracef = nil
	w := New(opts)
	w.newSource = func(bool, func(string) bool) (source, error) { return src, nil }
	w.Add(dir)
	out := start(t, w)
	<-src.dirs
	select {
	case <-src.set:
	default:
		t.Fatal("Watcher did not give the source a path filter")
	}

	// A burst far past the queue's bound below node_modules is dropped
	// before it is queued: no lost events, no full rescan.
	var fulls atomic.Int32
	w.mu.Lock()
	w.onFull = func() { fulls.Add(1) }
	w.mu.Unlock()
	burst := make([]string, 0, 2*queueCap)
	for i := range 2 * queueCap {
		burst = append(burst, filepath.Join(dir, "node_modules", fmt.Sprintf("dep%d", i), "index.js"))
	}
	src.pushAll(burst)
	if src.isAll() {
		t.Fatal("the queue overflowed on ignored paths")
	}
	a := filepath.Join(dir, "src", "a.go")
	touch(t, a, "package a")
	src.pushAll([]string{a, dir})
	expect(t, out, "change beside the filtered burst", ev(Create, a))
	if n := fulls.Load(); n != 0 {
		t.Fatalf("%d full rescans after the burst, want 0", n)
	}

	// Without patterns there is nothing to filter by.
	plain := newFilterSource()
	w2 := New(Options{Recursive: true, Sweep: Disabled})
	w2.newSource = func(bool, func(string) bool) (source, error) { return plain, nil }
	w2.Add(t.TempDir())
	start(t, w2)
	<-plain.dirs
	if plain.pathFilter() != nil {
		t.Fatal("a source was given a path filter without Ignore patterns")
	}
}

func TestTreeInjectsPathFilter(t *testing.T) {
	ig, err := NewIgnore(IgnoreOptions{Patterns: []string{"node_modules"}})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	src := newFilterSource()
	tree := NewTree(TreeOptions{Ignore: ig, Settle: Disabled})
	tree.newSource = func(bool, func(string) bool) (source, error) { return src, nil }
	tree.Add(dir)
	batches, errFn := tree.Batches(context.Background())
	go func() {
		<-src.dirs
		burst := make([]string, 0, 2*queueCap)
		for i := range 2 * queueCap {
			burst = append(burst, filepath.Join(dir, "node_modules", fmt.Sprintf("f%d.js", i)))
		}
		src.pushAll(burst)
		if src.isAll() {
			t.Error("the queue overflowed on ignored paths")
		}
		src.pushAll([]string{filepath.Join(dir, "main.go")})
	}()
	for b := range batches {
		if b.Lost {
			t.Errorf("batch %+v reports lost events", b)
		}
		if len(b.Dirs) != 1 || b.Dirs[0] != dir {
			t.Errorf("batch dirs = %v, want [%s]", b.Dirs, dir)
		}
		break
	}
	if err := errFn(); err != nil {
		t.Fatal(err)
	}
	if src.pathFilter() == nil {
		t.Fatal("Tree did not give the source a path filter")
	}
	if !src.pathFilter()(filepath.Join(dir, "node_modules", "x")) || src.pathFilter()(dir) {
		t.Fatal("Tree's path filter judges wrongly")
	}
}

// TestNativeSourcePathFilterBurst floods node_modules below a real macOS
// or Windows source given a path filter and checks the queue never
// overflows into a full rescan while a change beside it still arrives.
func TestNativeSourcePathFilterBurst(t *testing.T) {
	if testing.Short() {
		t.Skip("writes thousands of files")
	}
	s, err := newSource(true, nil)
	if err != nil {
		t.Skipf("no native source: %v", err)
	}
	defer s.close()
	pf, ok := s.(pathFilterSetter)
	if !ok {
		t.Skipf("the %s source takes no path filter", runtime.GOOS)
	}
	ig, err := NewIgnore(IgnoreOptions{Patterns: []string{"node_modules"}})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	mkdir(t, filepath.Join(dir, "src"))
	var rs rootSnapshot
	rs.store([]string{dir})
	pf.setPathFilter(fixedPatternFilter(ig, &rs))
	if err := s.watch([]string{dir}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // let the stream start

	nm := filepath.Join(dir, "node_modules")
	mkdir(t, nm)
	n := queueCap + queueCap/4
	for i := range n {
		write(t, filepath.Join(nm, fmt.Sprintf("f%05d.js", i)), "x")
	}
	marker := filepath.Join(dir, "src", "marker.go")
	write(t, marker, "package src")

	sawMarker := false
	deadline := time.Now().Add(10 * time.Second)
	var quietUntil time.Time
	for {
		select {
		case <-s.wake():
		case <-time.After(50 * time.Millisecond):
		}
		paths, all, err := s.take()
		if err != nil {
			t.Fatal(err)
		}
		if all {
			if runtime.GOOS == "windows" {
				t.Skip("the kernel's change buffer overflowed before the filter ran")
			}
			t.Fatal("the queue overflowed below an ignored directory")
		}
		for _, p := range paths {
			if strings.Contains(p, "node_modules") {
				t.Fatalf("filtered path %q was queued", p)
			}
			if filepath.Base(p) == "marker.go" {
				sawMarker = true
			}
		}
		if sawMarker && quietUntil.IsZero() {
			quietUntil = time.Now().Add(200 * time.Millisecond)
		}
		if !quietUntil.IsZero() && time.Now().After(quietUntil) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the change beside the burst never arrived")
		}
	}
}
