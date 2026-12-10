package fswatch

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Sync, with no Run, scans by itself: each way a file changes is seen.
func TestSync(t *testing.T) {
	dir := t.TempDir()
	a, b, c := filepath.Join(dir, "a"), filepath.Join(dir, "b"), filepath.Join(dir, "c")
	touch(t, a, "a")
	touch(t, b, "b")
	w := New(Options{NoNotify: true})
	w.Add(a, b, c)
	if got := mustSync(t, w); len(got.Changes) != 0 {
		t.Fatalf("first scan reported %v", got.Changes)
	}
	if w.Len() != 3 {
		t.Errorf("Len = %d, want 3", w.Len())
	}

	touch(t, a, "a2")
	if got := mustSync(t, w).Changes; !slices.Equal(got, []Event{ev(Write, a)}) {
		t.Errorf("after modifying a: %v", got)
	}
	if got := mustSync(t, w).Changes; len(got) != 0 {
		t.Errorf("a change was reported twice: %v", got)
	}

	remove(t, b)
	if got := mustSync(t, w).Changes; !slices.Equal(got, []Event{ev(Remove, b)}) {
		t.Errorf("after removing b: %v", got)
	}

	// A path given that did not exist and now does.
	touch(t, c, "c")
	if got := mustSync(t, w).Changes; !slices.Equal(got, []Event{ev(Create, c)}) {
		t.Errorf("after creating c: %v", got)
	}

	// An editor's save by rename: same name, new file.
	tmp := filepath.Join(t.TempDir(), "a.tmp")
	touch(t, tmp, "a3-renamed")
	rename(t, tmp, a)
	if got := mustSync(t, w).Changes; !slices.Equal(got, []Event{ev(Write, a)}) {
		t.Errorf("after replacing a by rename: %v", got)
	}

	// Deleted and made again between two scans: written.
	remove(t, c)
	touch(t, c, "c again")
	if got := mustSync(t, w).Changes; !slices.Equal(got, []Event{ev(Write, c)}) {
		t.Errorf("after deleting and making c again: %v", got)
	}
}

func TestSetKeepsStamps(t *testing.T) {
	dir := t.TempDir()
	a, b := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	touch(t, a, "a")
	touch(t, b, "b")
	w := New(Options{NoNotify: true})
	w.Set([]string{a})
	touch(t, a, "a2")
	// A change made before the set is replaced is still reported; a path
	// new to the set is not reported for existing.
	if added := w.Set([]string{a, b}); !slices.Equal(added, []string{b}) {
		t.Errorf("Set added %v, want [b]", added)
	}
	if got := mustSync(t, w).Changes; !slices.Equal(got, []Event{ev(Write, a)}) {
		t.Errorf("after Set: %v, want a written", got)
	}
	w.Set([]string{b})
	touch(t, a, "a3")
	if got := mustSync(t, w).Changes; len(got) != 0 {
		t.Errorf("a path dropped from the set was reported: %v", got)
	}
}

func TestAddRemove(t *testing.T) {
	dir := t.TempDir()
	mkfiles(t, dir, map[string]string{"a": "a", "b": "b", "sub/c": "c"})
	w := New(Options{NoNotify: true})
	w.Add(dir)
	// The directory, its two files and its subdirectory; not what is in
	// that, without Recursive.
	if w.Len() != 4 {
		t.Errorf("Len = %d, want 4", w.Len())
	}
	w.Add(filepath.Join(dir, "a")) // given too: no more paths
	if w.Len() != 4 {
		t.Errorf("Len after adding an entry = %d, want 4", w.Len())
	}
	w.Remove(dir)
	if w.Len() != 1 {
		t.Errorf("Len after removing the directory = %d, want the file given", w.Len())
	}
	touch(t, filepath.Join(dir, "b"), "b2")
	touch(t, filepath.Join(dir, "a"), "a2")
	got := mustSync(t, w).Changes
	if !slices.Equal(got, []Event{ev(Write, filepath.Join(dir, "a"))}) {
		t.Errorf("after Remove: %v, want only a", got)
	}
}

// A directory given stands for its entries: those added, written and
// removed, and a rename as a remove and a create.
func TestDirectory(t *testing.T) {
	forBoth(t, func(t *testing.T, poll bool) {
		dir := t.TempDir()
		mkfiles(t, dir, map[string]string{"a": "a"})
		w := New(testOptions(t, poll))
		w.Add(dir)
		out := start(t, w)
		a, x := filepath.Join(dir, "a"), filepath.Join(dir, "x")

		write(t, x, "x")
		expect(t, out, "a file added", ev(Create, x))
		write(t, x, "x2")
		expect(t, out, "a file written", ev(Write, x))
		y := filepath.Join(dir, "y")
		rename(t, x, y)
		expect(t, out, "a file renamed", ev(Remove, x), ev(Create, y))
		remove(t, y)
		expect(t, out, "a file removed", ev(Remove, y))

		sub := filepath.Join(dir, "sub")
		mkdir(t, sub)
		expect(t, out, "a directory made", dirEv(Create, sub))
		// Not recursive: what is in it is not watched.
		write(t, filepath.Join(sub, "f"), "f")
		none(t, out, "a file in a subdirectory")

		write(t, a, "a2")
		expect(t, out, "the first file written", ev(Write, a))
	})
}

// A recursive watch follows directories made below it, and leaves out
// what Ignore ignores.
func TestRecursive(t *testing.T) {
	forBoth(t, func(t *testing.T, poll bool) {
		dir := t.TempDir()
		mkfiles(t, dir, map[string]string{"a/b/c": "c", "node_modules/m/i.js": "x", "out/bin": "x"})
		o := testOptions(t, poll)
		o.Recursive = true
		ig, err := NewIgnore(IgnoreOptions{Defaults: true, Dirs: []string{filepath.Join(dir, "out")}})
		if err != nil {
			t.Fatal(err)
		}
		o.Ignore = ig
		w := New(o)
		w.Add(dir)
		out := start(t, w)
		// dir, a, a/b, a/b/c
		if w.Len() != 4 {
			t.Errorf("Len = %d, want 4", w.Len())
		}

		c := filepath.Join(dir, "a", "b", "c")
		write(t, c, "c2")
		expect(t, out, "a file deep down written", ev(Write, c))

		d := filepath.Join(dir, "a", "d")
		mkdir(t, filepath.Join(d, "e"))
		f := filepath.Join(d, "e", "f")
		write(t, f, "f")
		expect(t, out, "a tree made", dirEv(Create, d), dirEv(Create, filepath.Join(d, "e")), ev(Create, f))
		write(t, f, "f2")
		expect(t, out, "a file in the new tree written", ev(Write, f))

		write(t, filepath.Join(dir, "node_modules", "m", "i.js"), "y")
		write(t, filepath.Join(dir, "out", "bin"), "y")
		mkdir(t, filepath.Join(dir, ".git"))
		write(t, filepath.Join(dir, ".git", "HEAD"), "ref")
		write(t, filepath.Join(dir, "a", "c.swp"), "swap")
		write(t, filepath.Join(dir, "a", "4913"), "")
		none(t, out, "ignored paths")

		remove(t, d)
		expect(t, out, "a tree removed", dirEv(Remove, d), dirEv(Remove, filepath.Join(d, "e")), ev(Remove, f))
	})
}

// An editor that saves by writing a temporary file and renaming it over
// the old one makes one change, to the file saved.
func TestRenameSave(t *testing.T) {
	forBoth(t, func(t *testing.T, poll bool) {
		dir := t.TempDir()
		main := filepath.Join(dir, "main.go")
		write(t, main, "package main\n")
		o := testOptions(t, poll)
		o.Ignore = DefaultIgnore()
		w := New(o)
		w.Add(dir)
		out := start(t, w)
		for i, tmp := range []string{main + "~", filepath.Join(dir, ".#main.go"), filepath.Join(dir, "main.go___jb_tmp___")} {
			write(t, tmp, fmt.Sprintf("package main // %d\n", i))
			rename(t, tmp, main)
			expect(t, out, "saved through "+filepath.Base(tmp), ev(Write, main))
		}
		// A file given, not its directory: the same.
		w.Set([]string{main})
		tmp := filepath.Join(dir, "save.tmp")
		write(t, tmp, "package main // given\n")
		rename(t, tmp, main)
		expect(t, out, "a file given saved", ev(Write, main))
		// Deleted, then made again, as some programs save.
		remove(t, main)
		time.Sleep(10 * time.Millisecond)
		write(t, main, "package main // made again\n")
		expect(t, out, "deleted and made again", ev(Write, main))
	})
}

// Changes made while the receiver is busy wait as one batch, and a burst
// of them is one batch.
func TestCoalesce(t *testing.T) {
	forBoth(t, func(t *testing.T, poll bool) {
		dir := t.TempDir()
		w := New(testOptions(t, poll))
		w.Add(dir)
		out := start(t, w)
		var want []Event
		for i := range 50 {
			p := filepath.Join(dir, fmt.Sprintf("f%02d", i))
			write(t, p, "x")
			want = append(want, ev(Create, p))
		}
		waitUntil(t, 5*time.Second, "all 50 files queued in outbox", func() bool {
			w.mu.Lock()
			defer w.mu.Unlock()
			return w.outbox != nil && len(w.outbox.Changes) == 50
		})
		f00 := filepath.Join(dir, "f00")
		touch(t, f00, "yy")
		waitUntil(t, 5*time.Second, "f00 write scanned into outbox", func() bool {
			w.mu.Lock()
			defer w.mu.Unlock()
			return w.files[f00].st.size == 2
		})
		select {
		case b := <-out:
			if !slices.Equal(b.Changes, want) {
				t.Errorf("one batch: %d changes %v, want the 50 files made", len(b.Changes), b.Changes)
			}
			if b.At.IsZero() {
				t.Error("the batch has no time")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("nothing reported")
		}
		none(t, out, "after the batch")
	})
}

func TestMerge(t *testing.T) {
	t0 := time.Now()
	b := Batch{At: t0.Add(time.Second), Changes: []Event{
		ev(Create, "a"), ev(Create, "b"), ev(Remove, "c"), ev(Write, "d"), {Path: "e", Op: Write, Same: true}, {Path: "f", Op: Write, Same: true},
	}}
	b.merge(Batch{At: t0, Changes: []Event{
		ev(Remove, "a"), ev(Write, "b"), ev(Create, "c"), ev(Remove, "d"), {Path: "e", Op: Write, Same: true}, ev(Write, "f"), ev(Create, "g"),
	}})
	want := []Event{ev(Create, "b"), ev(Write, "c"), ev(Remove, "d"), {Path: "e", Op: Write, Same: true}, ev(Write, "f"), ev(Create, "g")}
	if !slices.Equal(b.Changes, want) || !b.At.Equal(t0) {
		t.Errorf("merged = %v at %v, want %v", b.Changes, b.At, want)
	}
}

// commentBlind is a Content that judges files by their lines that are not
// comments.
var commentBlind = Content{
	Match: func(p string) bool { return strings.HasSuffix(p, ".src") },
	Sum: func(_ string, data []byte) string {
		var keep []string
		for l := range strings.SplitSeq(string(data), "\n") {
			if l = strings.TrimSpace(l); l != "" && !strings.HasPrefix(l, "#") {
				keep = append(keep, l)
			}
		}
		return strings.Join(keep, "\n")
	},
}

func TestContent(t *testing.T) {
	forBoth(t, func(t *testing.T, poll bool) {
		dir := t.TempDir()
		src, other := filepath.Join(dir, "a.src"), filepath.Join(dir, "b.txt")
		write(t, src, "one\n")
		write(t, other, "one\n")
		o := testOptions(t, poll)
		o.Content = commentBlind
		w := New(o)
		w.Add(dir)
		out := start(t, w)

		write(t, src, "# a comment\none\n")
		expect(t, out, "a comment", Event{Path: src, Op: Write, Same: true})
		write(t, src, "# a comment\none\ntwo\n")
		expect(t, out, "a real edit", ev(Write, src))
		write(t, other, "# not judged\none\n")
		expect(t, out, "a file not judged", ev(Write, other))
		// A file made is judged from then on.
		n := filepath.Join(dir, "new.src")
		write(t, n, "x\n")
		expect(t, out, "a file made", ev(Create, n))
		write(t, n, "x\n# later\n")
		expect(t, out, "a comment in the file made", Event{Path: n, Op: Write, Same: true})
	})
}

func TestFilter(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "a.src")
	write(t, src, "one\n")
	o := testOptions(t, true)
	o.Content = commentBlind
	o.Filter = func(e Event) bool { return !e.Same }
	w := New(o)
	w.Add(dir)
	out := start(t, w)
	write(t, src, "# a comment\none\n")
	none(t, out, "a comment, filtered out")
	write(t, src, "two\n")
	expect(t, out, "a real edit", ev(Write, src))
}

// A scan that catches a save between its truncating the file and writing
// it sees an empty file. The edit is judged by what the save writes: one
// to a comment is not a real change because the file was empty in passing.
func TestTruncatedSave(t *testing.T) {
	path := filepath.Join(t.TempDir(), "main.src")
	const src = "one\ntwo\n"
	touch(t, path, src)
	w := New(Options{NoNotify: true, Content: commentBlind, Steady: 2 * time.Second})
	w.Add(path)
	w.waitBG() // the fingerprint is taken

	touch(t, path, "")
	done := make(chan error, 1)
	go func() {
		time.Sleep(10 * time.Millisecond)
		done <- retry(func() error { return os.WriteFile(path, []byte(src+"# A comment.\n"), 0o644) })
	}()
	got := mustSync(t, w).Changes
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []Event{{Path: path, Op: Write, Same: true}}) {
		t.Errorf("got %v, want the comment's edit the same", got)
	}
	if got := mustSync(t, w).Changes; len(got) > 0 {
		t.Errorf("the next scan judges the file again: %v", got)
	}
}

// A file without Content found empty is looked at again before it is
// reported, so that it is reported once, whole; one that stays empty is
// reported when the time is up.
func TestSteady(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "data")
	touch(t, path, "one")
	w := New(Options{NoNotify: true, Steady: time.Second})
	w.Add(path)

	touch(t, path, "")
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		close(started)
		time.Sleep(20 * time.Millisecond)
		const data = "the whole of it"
		err := retry(func() error { return os.WriteFile(path, []byte(data), 0o644) })
		if err == nil {
			future := time.Now().Add(time.Duration(len(data)+1) * time.Second)
			err = retry(func() error { return os.Chtimes(path, future, future) })
		}
		done <- err
	}()
	<-started
	if got := mustSync(t, w).Changes; !slices.Equal(got, []Event{ev(Write, path)}) {
		t.Errorf("got %v, want one write", got)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := mustSync(t, w).Changes; len(got) > 0 {
		t.Errorf("the save was reported in two parts: %v", got)
	}

	w2 := New(Options{NoNotify: true, Steady: 150 * time.Millisecond})
	w2.Add(path)
	touch(t, path, "")
	start := time.Now()
	if got := mustSync(t, w2).Changes; !slices.Equal(got, []Event{ev(Write, path)}) {
		t.Errorf("an emptied file: %v", got)
	}
	if d := time.Since(start); d < 100*time.Millisecond || d > 5*time.Second {
		t.Errorf("an emptied file was reported after %s, want about Steady", d)
	}
}

// A source that lost events has everything listed again, which finds a
// file that a scan of the stamps alone cannot: here the directory's time
// is put back as it was.
func TestLostEventsRescan(t *testing.T) {
	dir := t.TempDir()
	fi, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	src := newFakeSource()
	o := testOptions(t, false)
	w := New(o)
	withFake(w, src)
	var fulls atomic.Int32
	w.onFull = func() { fulls.Add(1) }
	w.Add(dir)
	out := start(t, w)

	x := filepath.Join(dir, "x")
	write(t, x, "x")
	if err := os.Chtimes(dir, fi.ModTime(), fi.ModTime()); err != nil {
		t.Fatal(err)
	}
	if got := mustSync(t, w).Changes; len(got) > 0 {
		t.Fatalf("a scan of the stamps found %v; the test cannot hide the file", got)
	}
	src.lost()
	expect(t, out, "after events were lost", ev(Create, x))
	if fulls.Load() != 1 {
		t.Errorf("%d full rescans, want 1", fulls.Load())
	}

	// Rescan does the same.
	y := filepath.Join(dir, "y")
	write(t, y, "y")
	if err := os.Chtimes(dir, fi.ModTime(), fi.ModTime()); err != nil {
		t.Fatal(err)
	}
	w.Rescan()
	expect(t, out, "after Rescan", ev(Create, y))
}

// A notification about a path in a directory given has the directory
// listed again, even when its time did not move; one about an ignored
// path does not.
func TestNotifiedPathRelists(t *testing.T) {
	dir := t.TempDir()
	fi, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	src := newFakeSource()
	o := testOptions(t, false)
	o.Ignore = DefaultIgnore()
	w := New(o)
	withFake(w, src)
	w.Add(dir)
	out := start(t, w)
	if got := <-src.dirs; !slices.Contains(got, dir) {
		t.Errorf("the source watches %v, want %s among them", got, dir)
	}

	x, swp := filepath.Join(dir, "x"), filepath.Join(dir, "x.swp")
	write(t, x, "x")
	write(t, swp, "x")
	os.Chtimes(dir, fi.ModTime(), fi.ModTime())
	src.push(swp)
	none(t, out, "an ignored path notified")
	src.push(x)
	expect(t, out, "a path notified", ev(Create, x))
}

// A source that fails leaves the watcher polling, saying why.
func TestSourceFailureFallsBack(t *testing.T) {
	dir := t.TempDir()
	src := newFakeSource()
	o := testOptions(t, false)
	var mu sync.Mutex
	var logged []string
	o.Logf = func(format string, args ...any) {
		mu.Lock()
		logged = append(logged, fmt.Sprintf(format, args...))
		mu.Unlock()
	}
	w := New(o)
	withFake(w, src)
	w.Add(dir)
	out := start(t, w)
	src.fail(errors.New("out of watches"))
	select {
	case <-src.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("the failed source was not closed")
	}
	mu.Lock()
	if len(logged) != 1 || !strings.Contains(logged[0], "out of watches") || !strings.Contains(logged[0], "every") {
		t.Errorf("logged %q", logged)
	}
	mu.Unlock()
	x := filepath.Join(dir, "x")
	write(t, x, "x")
	expect(t, out, "a change found by polling", ev(Create, x))
}

func TestQueueOverflow(t *testing.T) {
	q := newQueue()
	for i := range queueCap + 1 {
		q.push(fmt.Sprint(i))
	}
	paths, all, err := q.take()
	if len(paths) != queueCap || !all || err != nil {
		t.Errorf("take = %d paths, all %v, err %v", len(paths), all, err)
	}
	if paths, all, _ := q.take(); len(paths) != 0 || all {
		t.Error("take did not empty the queue")
	}
}

// Run, when its context is done, leaves no goroutine behind: not its
// own, not the source's, not the fingerprinting's.
func TestNoLeaks(t *testing.T) {
	forBoth(t, func(t *testing.T, poll bool) {
		dir := t.TempDir()
		mkfiles(t, dir, map[string]string{"a.src": "a", "sub/b.src": "b"})
		before := runtime.NumGoroutine()
		reported := time.NewTimer(5 * time.Second)
		defer reported.Stop()
		for range 3 {
			o := testOptions(t, poll)
			o.Recursive = true
			o.Content = commentBlind
			w := New(o)
			w.Add(dir)
			ctx, cancel := context.WithCancel(context.Background())
			out := make(chan Batch)
			done := make(chan struct{})
			go func() {
				w.Run(ctx, out)
				close(done)
			}()
			time.Sleep(50 * time.Millisecond)
			write(t, filepath.Join(dir, "sub", "b.src"), "b2")
			reported.Reset(5 * time.Second)
			select {
			case <-out:
			case <-reported.C:
				t.Fatal("nothing reported")
			}
			w.Set([]string{dir, filepath.Join(dir, "c.src")})
			cancel()
			<-done
		}
		deadline := time.Now().Add(2 * time.Second)
		for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if n := runtime.NumGoroutine(); n > before {
			buf := make([]byte, 1<<16)
			t.Errorf("%d goroutines after, %d before:\n%s", n, before, buf[:runtime.Stack(buf, true)])
		}
	})
}

// A large tree dropped from the set leaves maps made again at the size of
// what is left, which still reports its changes.
func TestDroppedTreeCompacts(t *testing.T) {
	big, small := t.TempDir(), t.TempDir()
	files := map[string]string{}
	for i := range compactBelow + 100 {
		files[fmt.Sprintf("d%d/f%d", i%50, i)] = "x"
	}
	mkfiles(t, big, files)
	a := filepath.Join(small, "a")
	touch(t, a, "a")
	w := New(Options{NoNotify: true, Recursive: true})
	w.Set([]string{big, small})
	if w.peak < compactBelow {
		t.Fatalf("peak %d after watching %d files", w.peak, len(files))
	}
	mustSync(t, w)
	w.Set([]string{small})
	if w.Len() != 2 || w.peak != 2 {
		t.Errorf("after the tree was dropped: %d paths, peak %d; want 2, 2", w.Len(), w.peak)
	}
	touch(t, a, "a2")
	if got := mustSync(t, w).Changes; !slices.Equal(got, []Event{ev(Write, a)}) {
		t.Errorf("after compacting: %v, want a written", got)
	}
}

// A scan with nothing changed allocates nothing per path watched.
func TestQuietScanAllocatesLittle(t *testing.T) {
	dir := t.TempDir()
	files := map[string]string{}
	for i := range 2000 {
		files[fmt.Sprintf("d%d/f%d", i%20, i)] = "x"
	}
	mkfiles(t, dir, files)
	w := New(Options{NoNotify: true, Recursive: true})
	w.Set([]string{dir})
	w.check(false, nil)
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	before := ms.TotalAlloc
	w.check(false, nil)
	runtime.ReadMemStats(&ms)
	// os.Stat's own garbage, some 200 bytes a path, is not the scan's;
	// a map of the stamps alone was more than that again.
	if per := (ms.TotalAlloc - before) / uint64(w.Len()); per > 400 {
		t.Errorf("a quiet scan allocated %d bytes a path", per)
	}
}

// Concurrent Sync calls without Run, and Sync racing with Run exit, never deadlock.
func TestSyncConcurrentAndRunExit(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a")
	touch(t, a, "a")
	w := New(Options{NoNotify: true, Poll: 20 * time.Millisecond})
	w.Add(a)

	// Two concurrent Sync calls without Run.
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, _ = w.Sync(ctx)
		})
	}
	wg.Wait()

	// Sync racing with Run starting and exiting repeatedly.
	deadlock := time.NewTimer(3 * time.Second)
	defer deadlock.Stop()
	for range 20 {
		ctx, cancel := context.WithCancel(context.Background())
		out := make(chan Batch, 1)
		runDone := make(chan struct{})
		go func() {
			w.Run(ctx, out)
			close(runDone)
		}()
		syncDone := make(chan struct{})
		go func() {
			sctx, scancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer scancel()
			_, _ = w.Sync(sctx)
			close(syncDone)
		}()
		cancel()
		deadlock.Reset(3 * time.Second)
		select {
		case <-syncDone:
		case <-deadlock.C:
			t.Fatal("Sync deadlocked while Run exited")
		}
		<-runDone
	}
}

// Sync while Run is active drains pending OS notifications before scanning.
func TestSyncDrainsPendingNotifications(t *testing.T) {
	dir := t.TempDir()
	fi, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	src := newFakeSource()
	o := testOptions(t, false)
	o.Settle = 5 * time.Second // keep settle timer pending when Sync runs
	w := New(o)
	withFake(w, src)
	w.Add(dir)
	_ = start(t, w)
	<-src.dirs

	x := filepath.Join(dir, "x")
	write(t, x, "x")
	if err := os.Chtimes(dir, fi.ModTime(), fi.ModTime()); err != nil {
		t.Fatal(err)
	}
	src.push(x)
	// Without draining src.take(), dir's unchanged mtime hides x from Sync.
	got := mustSync(t, w).Changes
	if !slices.Equal(got, []Event{ev(Create, x)}) {
		t.Fatalf("Sync got %v, want %v", got, []Event{ev(Create, x)})
	}
}

// Concurrent Add/Set with fingerprinting racing with Run exit never panics on WaitGroup.
func TestFingerprintRunExitNoRace(t *testing.T) {
	dir := t.TempDir()
	files := make([]string, 8)
	for i := range files {
		files[i] = filepath.Join(dir, fmt.Sprintf("f%d.src", i))
		touch(t, files[i], "one\n")
	}
	w := New(Options{NoNotify: true, Poll: 10 * time.Millisecond, Content: commentBlind})
	for range 15 {
		ctx, cancel := context.WithCancel(context.Background())
		out := make(chan Batch, 4)
		done := make(chan struct{})
		go func() {
			w.Run(ctx, out)
			close(done)
		}()
		var wg sync.WaitGroup
		wg.Go(func() {
			for _, f := range files {
				w.Add(f)
			}
			w.Set(files)
		})
		cancel()
		<-done
		wg.Wait()
	}
}

type blockingWatchSource struct {
	*fakeSource
	calls   int
	inWatch chan struct{}
	release chan struct{}
}

func (b *blockingWatchSource) watch(dirs []string) error {
	b.calls++
	if b.calls == 2 {
		close(b.inWatch)
		<-b.release
	}
	return b.fakeSource.watch(dirs)
}

// A change occurring while Set is reconfiguring OS watches is caught by the
// post-rewatch scan without waiting for the safety-net rescan.
func TestSetRewatchCatchesConcurrentChange(t *testing.T) {
	dir := t.TempDir()
	main := filepath.Join(dir, "main.go")
	write(t, main, "package main\n")
	src := &blockingWatchSource{
		fakeSource: newFakeSource(),
		inWatch:    make(chan struct{}),
		release:    make(chan struct{}),
	}
	o := testOptions(t, false)
	w := New(o)
	w.newSource = func(bool, func(string) bool) (source, error) { return src, nil }
	w.Add(dir)
	out := start(t, w)
	<-src.dirs

	// Switch to watching only the file, wait until Run is mid-rewatch, then
	// replace the file without emitting any OS notification from the source.
	w.Set([]string{main})
	<-src.inWatch
	tmp := filepath.Join(dir, "save.tmp")
	write(t, tmp, "package main // given\n")
	rename(t, tmp, main)
	close(src.release)
	<-src.dirs
	expect(t, out, "change during Set rewatch", ev(Write, main))
}

// Duplicate Remove deltas for the same path produce a single Remove event.
func TestJudgeDeduplicatesRemoves(t *testing.T) {
	w := New(Options{NoNotify: true, Steady: -1})
	st := stamp{flags: stampExist, size: 4}
	evs := w.judge([]delta{
		{path: "/tmp/a", old: st, new: stamp{}},
		{path: "/tmp/a", old: st, new: stamp{}},
		{path: "/tmp/b", old: stamp{}, new: stamp{}}, // create+drop cancelled
	})
	want := []Event{{Path: "/tmp/a", Op: Remove}}
	if !slices.Equal(evs, want) {
		t.Fatalf("judge = %v, want %v", evs, want)
	}
}

func TestEmptyPathIgnored(t *testing.T) {
	w := New(Options{NoNotify: true})
	w.Add("")
	if w.Len() != 0 {
		t.Fatalf("Add(\"\") watched %d paths, want 0", w.Len())
	}
	if added := w.Set([]string{""}); len(added) != 0 || w.Len() != 0 {
		t.Fatalf("Set([\"\"]) = %v, len %d; want empty, 0", added, w.Len())
	}
	w.Remove("")
}

func TestRelativePath(t *testing.T) {
	dir := t.TempDir()
	mkfiles(t, dir, map[string]string{"a.txt": "one", "sub/b.txt": "two"})
	t.Chdir(dir)

	o := testOptions(t, false)
	o.Recursive = true
	w := New(o)
	w.Add(".")
	out := start(t, w)

	write(t, "a.txt", "one-updated")
	expect(t, out, "relative file written", ev(Write, "a.txt"))
	write(t, filepath.Join("sub", "c.txt"), "three")
	expect(t, out, "relative subdir file created", ev(Create, filepath.Join("sub", "c.txt")))
}

func TestReadyLifecycleAndStartupChange(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a")
	touch(t, a, "one")

	o := testOptions(t, false)
	o.Sweep = Disabled // disabled so startup scan must catch pre-Run change
	w := New(o)
	w.Add(dir)

	// Modify between Add and Run: caught by initial scan without waiting for Rescan.
	touch(t, a, "two")
	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan Batch, 1)
	done := make(chan struct{})
	go func() {
		w.Run(ctx, out)
		close(done)
	}()
	<-w.Ready()
	expect(t, out, "change between Add and Run", ev(Write, a))
	cancel()
	<-done

	// Ready resets for the next Run and unblocks on an already-canceled context.
	canceled, ccancel := context.WithCancel(context.Background())
	ccancel()
	ready := w.Ready()
	select {
	case <-ready:
		t.Fatal("Ready was already closed before second Run")
	default:
	}
	w.Run(canceled, out)
	select {
	case <-ready:
	default:
		t.Fatal("Ready was not closed after early-canceled Run")
	}
}

func TestSyncContextCancel(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a")
	touch(t, a, "one")

	w := New(Options{NoNotify: true, Poll: time.Hour})
	w.Add(a)

	// Idle Sync with canceled context returns error without advancing stamps.
	touch(t, a, "two")
	cctx, ccancel := context.WithCancel(context.Background())
	ccancel()
	if _, err := w.Sync(cctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Sync(canceled) err = %v, want context.Canceled", err)
	}
	if got := mustSync(t, w).Changes; !slices.Equal(got, []Event{ev(Write, a)}) {
		t.Fatalf("change lost after canceled idle Sync: %v", got)
	}

	// Active Run: canceled Sync returns error and preserves pending changes for out.
	out := start(t, w)
	touch(t, a, "three")
	if _, err := w.Sync(cctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Sync(canceled) while running err = %v, want context.Canceled", err)
	}
	if got := mustSync(t, w).Changes; !slices.Equal(got, []Event{ev(Write, a)}) {
		t.Fatalf("Sync after canceled Sync got %v, want write", got)
	}
	_ = out
}

func TestNegativeSettleAndRescan(t *testing.T) {
	dir := t.TempDir()
	src := newFakeSource()
	w := New(Options{
		Settle: -1,
		Sweep:  Disabled,
		Poll:   30 * time.Millisecond,
	})
	withFake(w, src)
	w.Add(dir)
	out := start(t, w)
	<-src.dirs

	// Immediate delivery without settle wait.
	a := filepath.Join(dir, "a")
	touch(t, a, "one")
	src.push(a)
	expect(t, out, "immediate with negative Settle", ev(Create, a))

	// Source failure still falls back to polling even when Rescan was disabled.
	src.fail(errors.New("boom"))
	b := filepath.Join(dir, "b")
	touch(t, b, "two")
	expect(t, out, "fallback poll after disabled Rescan", ev(Create, b))
}

// Returning an empty string from Content.Sum still participates in Same
// comparison, and stateful non-thread-safe Match/Sum hooks are serialized.
func TestContentEmptySumAndSerialized(t *testing.T) {
	dir := t.TempDir()
	f := filepath.Join(dir, "only.src")
	touch(t, f, "# first comment\n")

	// Intentionally unsynchronized state: -race catches any concurrent calls.
	var calls int
	w := New(Options{
		NoNotify: true,
		Poll:     10 * time.Millisecond,
		Content: Content{
			Match: func(p string) bool {
				calls++
				return strings.HasSuffix(p, ".src")
			},
			Sum: func(_ string, data []byte) string {
				calls++
				return commentBlind.Sum("", data)
			},
		},
	})
	w.Add(f)
	w.waitBG()

	// Both versions sum to "" -> Same must be true.
	touch(t, f, "# second comment\n")
	got := mustSync(t, w).Changes
	if !slices.Equal(got, []Event{{Path: f, Op: Write, Same: true}}) {
		t.Fatalf("empty sum edit = %v, want Write Same=true", got)
	}

	// Concurrent Add (triggering background fingerprint) and Sync must not race.
	var wg sync.WaitGroup
	for i := range 8 {
		p := filepath.Join(dir, fmt.Sprintf("c%d.src", i))
		touch(t, p, "# c\n")
		wg.Go(func() { w.Add(p) })
		wg.Go(func() { _, _ = w.Sync(context.Background()) })
	}
	wg.Wait()
	w.waitBG()
	if calls == 0 {
		t.Fatal("Content hooks were never called")
	}
}

// Editing .gitignore automatically resets an attached *Ignore and updates
// the watched set without manual Reset/Rescan calls.
func TestGitIgnoreAutoResetAndRescan(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("no git")
	}
	root := t.TempDir()
	if out, err := exec.Command("git", "-C", root, "init", "-q").CombinedOutput(); err != nil {
		t.Fatalf("git init: %v\n%s", err, out)
	}
	mkfiles(t, root, map[string]string{
		".gitignore":     "generated/\n",
		"generated/g.go": "package generated\n",
		"main.go":        "package main\n",
	})
	ig, err := NewIgnore(IgnoreOptions{Patterns: []string{".git"}, Git: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ig.Close() })
	w := New(Options{NoNotify: true, Recursive: true, Ignore: ig})
	w.Add(root)
	// root, .gitignore, main.go (generated/ is ignored)
	if w.Len() != 3 {
		t.Fatalf("initial Len = %d, want 3", w.Len())
	}

	// Un-ignore generated/ by editing .gitignore: Sync picks up generated/ automatically.
	touch(t, filepath.Join(root, ".gitignore"), "")
	got := mustSync(t, w).Changes
	genDir := filepath.Join(root, "generated")
	genFile := filepath.Join(genDir, "g.go")
	if !slices.Contains(got, ev(Create, genFile)) || !slices.Contains(got, dirEv(Create, genDir)) {
		t.Fatalf("after un-ignoring: got %v, want generated/ and g.go created", got)
	}

	// Re-ignore generated/ via .gitignore: generated/ is dropped automatically.
	touch(t, filepath.Join(root, ".gitignore"), "generated/\n")
	got = mustSync(t, w).Changes
	if !slices.Contains(got, ev(Remove, genFile)) {
		t.Fatalf("after re-ignoring: got %v, want g.go removed", got)
	}
	if w.Len() != 3 {
		t.Fatalf("Len after re-ignoring = %d, want 3", w.Len())
	}
}

// Unreadable directories log once via Options.Logf instead of failing silently
// or spamming on every scan.
func TestReadDirErrorLoggedOnce(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("chmod 0000 is not enforced on windows or as root")
	}
	dir := t.TempDir()
	locked := filepath.Join(dir, "locked")
	mkdir(t, locked)
	if err := os.Chmod(locked, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })

	var mu sync.Mutex
	var logs []string
	w := New(Options{
		NoNotify:  true,
		Recursive: true,
		Logf: func(format string, args ...any) {
			mu.Lock()
			logs = append(logs, fmt.Sprintf(format, args...))
			mu.Unlock()
		},
	})
	w.Add(dir)
	w.check(true, nil)
	w.check(true, nil)

	mu.Lock()
	defer mu.Unlock()
	if len(logs) != 1 || !strings.Contains(logs[0], locked) {
		t.Fatalf("logs = %q, want 1 error mentioning %s", logs, locked)
	}
}

// FIFOs matched by Content.Match must never hang fingerprint, lookOnce, or readFile.
func TestFIFONoHang(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("FIFOs are Unix-specific")
	}
	if _, err := exec.LookPath("mkfifo"); err != nil {
		t.Skip("mkfifo not available")
	}
	dir := t.TempDir()
	fifo := filepath.Join(dir, "pipe.src")
	if out, err := exec.Command("mkfifo", fifo).CombinedOutput(); err != nil {
		t.Fatalf("mkfifo: %v\n%s", err, out)
	}

	// Direct readFile check: O_NONBLOCK + Fstat rejects non-regular files immediately.
	if _, err := readFile(fifo, 0); !errors.Is(err, errNotRegular) {
		t.Fatalf("readFile(fifo) err = %v, want errNotRegular", err)
	}

	var sumCalls atomic.Int32
	w := New(Options{
		NoNotify: true,
		Poll:     20 * time.Millisecond,
		Content: Content{
			Match: func(p string) bool { return strings.HasSuffix(p, ".src") },
			Sum: func(_ string, data []byte) string {
				sumCalls.Add(1)
				return string(data)
			},
		},
	})
	w.Add(dir)
	w.waitBG()

	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan Batch, 4)
	done := make(chan struct{})
	go func() {
		w.Run(ctx, out)
		close(done)
	}()
	<-w.Ready()

	// Bump the FIFO's mtime so a scan observes a change and runs steady/lookOnce.
	future := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(fifo, future, future); err != nil {
		t.Fatal(err)
	}
	syncCtx, syncCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer syncCancel()
	if _, err := w.Sync(syncCtx); err != nil {
		t.Fatalf("Sync on FIFO: %v", err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run hung on FIFO")
	}
	if sumCalls.Load() != 0 {
		t.Errorf("Content.Sum called %d times on FIFO, want 0", sumCalls.Load())
	}
}

func TestBatchMergeEmptyDirAndOutboxRetention(t *testing.T) {
	// Canceling all events in merge resets At and clears backing tail.
	t0 := time.Now()
	b := Batch{At: t0, Changes: []Event{ev(Create, "a")}}
	orig := b.Changes[:cap(b.Changes)]
	b.merge(Batch{At: t0.Add(time.Second), Changes: []Event{ev(Remove, "a")}})
	if len(b.Changes) != 0 || !b.At.IsZero() {
		t.Fatalf("canceled merge = %+v, want empty with zero At", b)
	}
	if orig[0] != (Event{}) {
		t.Fatalf("backing tail not cleared: %+v", orig[0])
	}

	// Directory merges never emit Write{Dir: true}.
	d := Batch{At: t0, Changes: []Event{dirEv(Remove, "d"), ev(Write, "f")}}
	d.merge(Batch{At: t0, Changes: []Event{dirEv(Create, "d"), dirEv(Create, "f")}})
	wantDir := []Event{dirEv(Create, "d"), dirEv(Create, "f")}
	if !slices.Equal(d.Changes, wantDir) {
		t.Fatalf("dir merge = %v, want %v", d.Changes, wantDir)
	}

	// Run outbox cancellation: Create then Remove cancels outbox to nil and sends nothing.
	dir := t.TempDir()
	w := New(Options{NoNotify: true, Poll: 20 * time.Millisecond, Steady: -1})
	w.Add(dir)
	out := make(chan Batch) // unbuffered
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		w.Run(ctx, out)
		close(done)
	}()
	<-w.Ready()

	a := filepath.Join(dir, "a")
	touch(t, a, "one")
	waitUntil(t, 2*time.Second, "Create(a) queued in outbox", func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.outbox != nil && len(w.outbox.Changes) == 1
	})
	remove(t, a)
	waitUntil(t, 2*time.Second, "outbox cleared after Remove(a)", func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.outbox == nil
	})
	none(t, out, "canceled outbox must not send empty batch")
	cancel()
	<-done

	// Run exit retains undelivered outbox for subsequent Sync().
	bFile := filepath.Join(dir, "b")
	touch(t, bFile, "v1")
	w2 := New(Options{NoNotify: true, Poll: 20 * time.Millisecond, Steady: -1})
	w2.Add(bFile)
	ctx2, cancel2 := context.WithCancel(context.Background())
	done2 := make(chan struct{})
	go func() {
		w2.Run(ctx2, make(chan Batch))
		close(done2)
	}()
	<-w2.Ready()
	touch(t, bFile, "v2")
	waitUntil(t, 2*time.Second, "Write(b) in outbox", func() bool {
		w2.mu.Lock()
		defer w2.mu.Unlock()
		return w2.outbox != nil && len(w2.outbox.Changes) == 1
	})
	cancel2()
	<-done2
	if got := mustSync(t, w2).Changes; !slices.Equal(got, []Event{ev(Write, bFile)}) {
		t.Fatalf("Sync after Run exit = %v, want Write(b)", got)
	}

	// Run exit retains undelivered outbox for a restarted Run().
	ctx3, cancel3 := context.WithCancel(context.Background())
	done3 := make(chan struct{})
	go func() {
		w2.Run(ctx3, make(chan Batch))
		close(done3)
	}()
	<-w2.Ready()
	touch(t, bFile, "v3")
	waitUntil(t, 2*time.Second, "Write(b) v3 in outbox", func() bool {
		w2.mu.Lock()
		defer w2.mu.Unlock()
		return w2.outbox != nil && len(w2.outbox.Changes) == 1
	})
	cancel3()
	<-done3

	out4 := start(t, w2)
	expect(t, out4, "retained outbox delivered on restarted Run", ev(Write, bFile))
}

func TestCompactIncludesRoots(t *testing.T) {
	dir := t.TempDir()
	keep := filepath.Join(dir, "keep")
	touch(t, keep, "v1")
	roots := make([]string, 0, compactBelow+101)
	roots = append(roots, keep)
	for i := range compactBelow + 100 {
		roots = append(roots, filepath.Join(dir, fmt.Sprintf("missing-%d", i)))
	}
	w := New(Options{NoNotify: true})
	w.Set(roots)
	if w.peak < compactBelow {
		t.Fatalf("peak = %d, want >= %d", w.peak, compactBelow)
	}
	w.Set([]string{keep})
	if w.Len() != 1 || w.peak != 1 || len(w.roots) != 1 {
		t.Fatalf("after compact: len=%d peak=%d roots=%d, want 1, 1, 1", w.Len(), w.peak, len(w.roots))
	}
	touch(t, keep, "v2")
	if got := mustSync(t, w).Changes; !slices.Equal(got, []Event{ev(Write, keep)}) {
		t.Fatalf("after compact Sync = %v, want Write(keep)", got)
	}
}

func TestFileDirTransitionsAndSettledSafety(t *testing.T) {
	t.Run("file_to_dir_and_dir_to_file_same_parent_mtime", func(t *testing.T) {
		dir := t.TempDir()
		item := filepath.Join(dir, "item.src")
		touch(t, item, "one\n")
		dirFI, err := os.Stat(dir)
		if err != nil {
			t.Fatal(err)
		}

		w := New(Options{NoNotify: true, Recursive: true, Content: commentBlind, Steady: -1})
		w.Add(dir)
		w.waitBG()

		w.mu.Lock()
		_, hadSum := w.sums[item]
		w.mu.Unlock()
		if !hadSum {
			t.Fatal("expected initial Content sum for item.src")
		}

		// Replace file with directory + child while keeping dir's mtime unchanged.
		remove(t, item)
		mkdir(t, item)
		child := filepath.Join(item, "child.txt")
		touch(t, child, "hi")
		if err := os.Chtimes(dir, dirFI.ModTime(), dirFI.ModTime()); err != nil {
			t.Fatal(err)
		}

		got := mustSync(t, w).Changes
		want := []Event{dirEv(Create, item), ev(Create, child)}
		if !slices.Equal(got, want) {
			t.Fatalf("file->dir = %v, want %v", got, want)
		}
		w.mu.Lock()
		_, stillHasSum := w.sums[item]
		w.mu.Unlock()
		if stillHasSum {
			t.Fatal("w.sums[item] was not deleted when file became directory")
		}

		// Replace directory back with file while keeping dir's mtime unchanged.
		remove(t, item)
		touch(t, item, "back\n")
		if err := os.Chtimes(dir, dirFI.ModTime(), dirFI.ModTime()); err != nil {
			t.Fatal(err)
		}

		got = mustSync(t, w).Changes
		want = []Event{ev(Create, item), ev(Remove, child)}
		if !slices.Equal(got, want) {
			t.Fatalf("dir->file = %v, want %v", got, want)
		}
	})

	t.Run("foldDeltas_preserves_order", func(t *testing.T) {
		dir := t.TempDir()
		p := filepath.Join(dir, "f.txt")
		touch(t, p, "content")
		st := stat(p)
		w := New(Options{NoNotify: true, Steady: -1})

		// [Remove, Create] must fold into Write, never invert into [Create, Remove] (dropped).
		got := w.judge([]delta{
			{path: p, old: st, new: stamp{}},
			{path: p, old: stamp{}, new: st},
		})
		if !slices.Equal(got, []Event{ev(Write, p)}) {
			t.Fatalf("Remove+Create = %v, want Write", got)
		}

		// [Create, Remove] must fold into nothing, never invert into [Remove, Create].
		got = w.judge([]delta{
			{path: p, old: stamp{}, new: st},
			{path: p, old: st, new: stamp{}},
		})
		if len(got) != 0 {
			t.Fatalf("Create+Remove = %v, want empty", got)
		}
	})

	t.Run("settled_generation_guards_readded_path", func(t *testing.T) {
		dir := t.TempDir()
		p := filepath.Join(dir, "a.src")
		touch(t, p, "v1\n")

		inSteady := make(chan struct{}, 1)
		var armSignal atomic.Bool
		w := New(Options{
			NoNotify: true,
			Steady:   200 * time.Millisecond,
			Content: Content{
				Match: func(path string) bool {
					if !strings.HasSuffix(path, ".src") {
						return false
					}
					if armSignal.CompareAndSwap(true, false) {
						select {
						case inSteady <- struct{}{}:
						default:
						}
					}
					return true
				},
				Sum: commentBlind.Sum,
			},
		})
		w.Add(p)
		w.waitBG()

		// Deterministic stale-generation check on settled().
		w.mu.Lock()
		oldEntry := w.files[p]
		w.mu.Unlock()

		w.Remove(p)
		touch(t, p, "fresh\n")
		w.Add(p)
		w.waitBG()

		staleLook := &look{
			ev:      ev(Write, p),
			d:       delta{path: p, old: oldEntry.st, new: oldEntry.st, gen: oldEntry.gen},
			content: true,
			prev:    stamp{flags: stampExist | stampRegular, size: 0},
			sum:     "stale",
			hasSum:  true,
			done:    true,
			steady:  true,
		}
		w.settled(staleLook)

		w.mu.Lock()
		gotEntry := w.files[p]
		gotSum := w.sums[p]
		w.mu.Unlock()
		if gotEntry.st.size != int64(len("fresh\n")) || gotSum.sum != "fresh" {
			t.Fatalf("stale settled overwrote re-added path: st=%+v sum=%+v", gotEntry.st, gotSum)
		}

		// Concurrent Sync + Remove + Add under -race.
		touch(t, p, "")
		armSignal.Store(true)
		syncDone := make(chan struct{})
		go func() {
			defer close(syncDone)
			_, _ = w.Sync(context.Background())
		}()
		<-inSteady
		w.Remove(p)
		touch(t, p, "fresh2\n")
		w.Add(p)
		w.waitBG()
		<-syncDone

		touch(t, p, "fresh2\n# comment\n")
		got := mustSync(t, w).Changes
		if !slices.Equal(got, []Event{{Path: p, Op: Write, Same: true}}) {
			t.Fatalf("after re-add comment edit = %v, want Write (same)", got)
		}
	})

	t.Run("settled_file_becomes_dir_during_steady", func(t *testing.T) {
		dir := t.TempDir()
		p := filepath.Join(dir, "x")
		touch(t, p, "file")
		w := New(Options{NoNotify: true, Recursive: true, Steady: 300 * time.Millisecond})
		w.Add(dir)

		touch(t, p, "")
		done := make(chan struct{})
		child := filepath.Join(p, "sub.txt")
		go func() {
			defer close(done)
			time.Sleep(25 * time.Millisecond)
			remove(t, p)
			mkdir(t, p)
			touch(t, child, "hi")
		}()

		_ = mustSync(t, w)
		<-done

		// Next Sync must see file->dir transition and discover child.
		got := mustSync(t, w).Changes
		want := []Event{dirEv(Create, p), ev(Create, child)}
		if !slices.Equal(got, want) {
			t.Fatalf("follow-up Sync = %v, want %v", got, want)
		}
	})

	t.Run("settled_file_vanishes_during_steady", func(t *testing.T) {
		dir := t.TempDir()
		w := New(Options{NoNotify: true, Steady: 300 * time.Millisecond})
		w.Add(dir)

		// Created empty file vanishes during steady -> no event, cleaned from w.files.
		c := filepath.Join(dir, "created")
		touch(t, c, "")
		go func() {
			time.Sleep(25 * time.Millisecond)
			remove(t, c)
		}()
		if got := mustSync(t, w).Changes; len(got) != 0 {
			t.Fatalf("created+vanished = %v, want empty", got)
		}
		if w.Len() != 1 {
			t.Fatalf("Len = %d after created+vanished, want 1", w.Len())
		}

		// Existing file truncated and removed during steady -> Remove once, no duplicate.
		e := filepath.Join(dir, "existing")
		touch(t, e, "hello")
		_ = mustSync(t, w)
		touch(t, e, "")
		go func() {
			time.Sleep(25 * time.Millisecond)
			remove(t, e)
		}()
		if got := mustSync(t, w).Changes; !slices.Equal(got, []Event{ev(Remove, e)}) {
			t.Fatalf("written+vanished = %v, want Remove", got)
		}
		if got := mustSync(t, w).Changes; len(got) != 0 {
			t.Fatalf("duplicate event after vanish: %v", got)
		}
	})
}

func TestReadDirResilienceLockSafetyAndIgnoredRoot(t *testing.T) {
	t.Run("remove_explicit_ignored_root", func(t *testing.T) {
		dir := t.TempDir()
		mkfiles(t, dir, map[string]string{
			"ignored/pkg/a.js": "v1",
			"x.swp":            "swap1",
		})
		igDir := filepath.Join(dir, "ignored")
		js := filepath.Join(igDir, "pkg", "a.js")
		swp := filepath.Join(dir, "x.swp")

		ig := IgnoreFunc(func(p string, isDir bool) bool {
			base := filepath.Base(p)
			return base == "ignored" || strings.HasSuffix(base, ".swp")
		})
		w := New(Options{NoNotify: true, Recursive: true, Ignore: ig})
		w.Add(dir)
		if w.Len() != 1 {
			t.Fatalf("Len before adding ignored roots = %d, want 1", w.Len())
		}
		w.Add(igDir, swp)
		if w.Len() != 5 {
			t.Fatalf("Len with explicit ignored roots = %d, want 5", w.Len())
		}
		// Relist dir while igDir and swp are explicit roots, then remove them.
		w.check(true, nil)
		w.Remove(igDir, swp)
		if w.Len() != 1 {
			t.Fatalf("Len after removing ignored roots = %d, want 1", w.Len())
		}
		touch(t, js, "v2")
		touch(t, swp, "swap2")
		if got := mustSync(t, w).Changes; len(got) != 0 {
			t.Fatalf("removed ignored roots still reported %v", got)
		}
	})

	t.Run("transient_readdir_eacces_preserves_entries", func(t *testing.T) {
		if runtime.GOOS == "windows" || os.Geteuid() == 0 {
			t.Skip("chmod 0111 is not enforced on windows or as root")
		}
		dir := t.TempDir()
		sub := filepath.Join(dir, "sub")
		a := filepath.Join(sub, "a.txt")
		mkfiles(t, dir, map[string]string{"sub/a.txt": "hello"})

		var mu sync.Mutex
		var logs []string
		w := New(Options{
			NoNotify:  true,
			Recursive: true,
			Logf: func(format string, args ...any) {
				mu.Lock()
				logs = append(logs, fmt.Sprintf(format, args...))
				mu.Unlock()
			},
		})
		w.Add(dir)
		// Execute-only: stat(sub/a.txt) succeeds, ReadDir(sub) fails with EACCES.
		if err := os.Chmod(sub, 0o111); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(sub, 0o755) })

		if got := w.check(true, nil).Changes; len(got) != 0 {
			t.Fatalf("transient EACCES emitted false events: %v", got)
		}
		if got := w.check(true, nil).Changes; len(got) != 0 {
			t.Fatalf("second EACCES scan emitted false events: %v", got)
		}
		// Existing file inside sub is still watched while sub cannot be listed.
		touch(t, a, "updated")
		if got := w.check(true, nil).Changes; !slices.Equal(got, []Event{ev(Write, a)}) {
			t.Fatalf("write to preserved entry = %v, want Write(a)", got)
		}
		mu.Lock()
		if len(logs) != 1 {
			t.Fatalf("logs = %q, want 1", logs)
		}
		mu.Unlock()

		// Restore readability and verify new files are discovered.
		if err := os.Chmod(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		b := filepath.Join(sub, "b.txt")
		touch(t, b, "new")
		if got := w.check(true, nil).Changes; !slices.Equal(got, []Event{ev(Create, b)}) {
			t.Fatalf("after chmod restore = %v, want Create(b)", got)
		}
	})

	t.Run("ignore_callback_calls_len_no_deadlock", func(t *testing.T) {
		dir := t.TempDir()
		mkfiles(t, dir, map[string]string{"a.txt": "a", "sub/b.txt": "b"})
		var w *Watcher
		var calls atomic.Int32
		w = New(Options{
			NoNotify:  true,
			Recursive: true,
			Ignore: IgnoreFunc(func(path string, isDir bool) bool {
				calls.Add(1)
				_ = w.Len()
				return false
			}),
		})
		done := make(chan struct{})
		go func() {
			defer close(done)
			w.Add(dir)
			w.Set([]string{dir})
			w.check(true, nil)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("IgnoreFunc calling w.Len() deadlocked")
		}
		if calls.Load() == 0 {
			t.Fatal("IgnoreFunc was never called")
		}
	})
}

func TestContentEmptyFileAndImmediateSum(t *testing.T) {
	dir := t.TempDir()
	f := filepath.Join(dir, "a.src")
	touch(t, f, "# comment\n")

	w := New(Options{NoNotify: true, Steady: 30 * time.Millisecond, Content: commentBlind})
	w.Add(f)
	w.waitBG()

	// Emptying a comment-only file keeps the same empty sum -> Same=true.
	touch(t, f, "")
	if got := mustSync(t, w).Changes; !slices.Equal(got, []Event{{Path: f, Op: Write, Same: true}}) {
		t.Fatalf("comment-only -> empty = %v, want Write (same)", got)
	}

	// Real content -> empty -> Same=false, and updates stored sum to "".
	touch(t, f, "code\n")
	if got := mustSync(t, w).Changes; !slices.Equal(got, []Event{ev(Write, f)}) {
		t.Fatalf("empty -> code = %v, want Write", got)
	}
	touch(t, f, "")
	if got := mustSync(t, w).Changes; !slices.Equal(got, []Event{ev(Write, f)}) {
		t.Fatalf("code -> empty = %v, want Write", got)
	}
	// Empty -> comment-only now compares against stored "" sum -> Same=true!
	touch(t, f, "# comment again\n")
	if got := mustSync(t, w).Changes; !slices.Equal(got, []Event{{Path: f, Op: Write, Same: true}}) {
		t.Fatalf("empty -> comment = %v, want Write (same)", got)
	}

	// Verify Content.Sum runs inside steady/lookOnce and clears l.data immediately.
	nonEmpty := filepath.Join(dir, "b.src")
	empty := filepath.Join(dir, "c.src")
	touch(t, nonEmpty, "hello\n")
	touch(t, empty, "")
	l1 := &look{ev: ev(Create, nonEmpty), d: delta{path: nonEmpty, new: stat(nonEmpty)}, content: true, prev: stat(nonEmpty)}
	l2 := &look{ev: ev(Create, empty), d: delta{path: empty, new: stat(empty)}, content: true, prev: stat(empty)}
	w.lookOnce(l1)
	w.lookOnce(l2)
	if !l1.done || !l1.hasSum || l1.data != nil {
		t.Fatalf("non-empty look after lookOnce = {done:%v hasSum:%v dataNil:%v}, want true,true,true", l1.done, l1.hasSum, l1.data == nil)
	}
	if l2.done || l2.data == nil || len(l2.data) != 0 {
		t.Fatalf("empty look after lookOnce = {done:%v data:%#v}, want done=false non-nil empty slice", l2.done, l2.data)
	}
}

func TestIdleSyncCancelDuringSteadyAndConcurrentAddShape(t *testing.T) {
	t.Run("idle_sync_cancel_during_steady_retains_outbox", func(t *testing.T) {
		dir := t.TempDir()
		a := filepath.Join(dir, "a")
		touch(t, a, "one")
		w := New(Options{NoNotify: true, Steady: 300 * time.Millisecond})
		w.Add(a)

		touch(t, a, "")
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()
		startTime := time.Now()
		_, err := w.Sync(ctx)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Sync err = %v, want DeadlineExceeded", err)
		}
		if d := time.Since(startTime); d > time.Second {
			t.Fatalf("Sync took %s to honor ctx cancel during steady", d)
		}
		// The already-absorbed Write(a) must be preserved in w.outbox for the next Sync.
		if got := mustSync(t, w).Changes; !slices.Equal(got, []Event{ev(Write, a)}) {
			t.Fatalf("follow-up Sync = %v, want Write(a)", got)
		}
	})

	t.Run("concurrent_add_during_scan_not_swallowed", func(t *testing.T) {
		dir1, dir2 := t.TempDir(), t.TempDir()
		a := filepath.Join(dir1, "a")
		b := filepath.Join(dir2, "b")
		touch(t, a, "a1")
		touch(t, b, "b1")

		src := newFakeSource()
		inFull := make(chan struct{})
		releaseFull := make(chan struct{})
		w := New(Options{Settle: Disabled, Sweep: Disabled, Poll: time.Hour, Steady: Disabled})
		withFake(w, src)
		w.onFull = func() {
			close(inFull)
			<-releaseFull
		}
		w.Add(a)
		out := start(t, w)
		<-src.dirs

		// Start a full rescan; onFull fires right after snapshot() captured old shape.
		w.Rescan()
		<-inFull

		// Concurrently Add(b) and modify b before watches include dir2 (no OS notice).
		w.Add(b)
		touch(t, b, "b2")
		close(releaseFull)
		<-src.dirs // rewatch includes dir2

		// onChanged must still scan because scanShape != watchShape.
		expect(t, out, "write to concurrently added path", ev(Write, b))
	})
}

func TestOpAndEventString(t *testing.T) {
	if got := Create.String(); got != "create" {
		t.Errorf("Create.String() = %q", got)
	}
	if got := Write.String(); got != "write" {
		t.Errorf("Write.String() = %q", got)
	}
	if got := Remove.String(); got != "remove" {
		t.Errorf("Remove.String() = %q", got)
	}
	if got := Op(99).String(); got != "Op(99)" {
		t.Errorf("Op(99).String() = %q", got)
	}
	if got := (Event{Path: "/a", Op: Write}).String(); got != "write /a" {
		t.Errorf("Event.String() = %q", got)
	}
	if got := (Event{Path: "/a", Op: Write, Same: true}).String(); got != "write /a (same)" {
		t.Errorf("Event(Same).String() = %q", got)
	}
}

func TestNewSourceFailureFallsBackToPolling(t *testing.T) {
	dir := t.TempDir()
	var mu sync.Mutex
	var logs []string
	w := New(Options{
		Poll: 20 * time.Millisecond,
		Logf: func(format string, args ...any) {
			mu.Lock()
			logs = append(logs, fmt.Sprintf(format, args...))
			mu.Unlock()
		},
	})
	w.newSource = func(bool, func(string) bool) (source, error) {
		return nil, errors.New("no system notify")
	}
	w.Add(dir)
	out := start(t, w)

	x := filepath.Join(dir, "x")
	touch(t, x, "hi")
	expect(t, out, "change found by fallback poll", ev(Create, x))

	mu.Lock()
	defer mu.Unlock()
	if len(logs) == 0 || !strings.Contains(logs[0], "no system notify") {
		t.Fatalf("logs = %q, want message containing 'no system notify'", logs)
	}
}

func TestExternalIgnoreResetWakesWatcher(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("no git")
	}
	root := t.TempDir()
	if out, err := exec.Command("git", "-C", root, "init", "-q").CombinedOutput(); err != nil {
		t.Fatalf("git init: %v\n%s", err, out)
	}
	mkfiles(t, root, map[string]string{
		"sub/gen/g.go": "package gen\n",
	})
	exclude := filepath.Join(root, ".git", "info", "exclude")
	write(t, exclude, "gen/\n")

	ig, err := NewIgnore(IgnoreOptions{Defaults: true, Git: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ig.Close() })
	src := newFakeSource()
	w := New(Options{Recursive: true, Ignore: ig, Sweep: Disabled, Settle: Disabled, Steady: Disabled})
	withFake(w, src)
	w.Add(filepath.Join(root, "sub"))
	out := start(t, w)
	<-src.dirs

	// Change .git/info/exclude outside the watched subdir and call ig.Reset().
	write(t, exclude, "")
	ig.Reset()
	expect(t, out, "external Ignore.Reset wakes Watcher",
		dirEv(Create, filepath.Join(root, "sub", "gen")),
		ev(Create, filepath.Join(root, "sub", "gen", "g.go")),
	)
}

func TestSyncMidFlightCancellations(t *testing.T) {
	t.Run("awaitBusy_canceled", func(t *testing.T) {
		dir := t.TempDir()
		a := filepath.Join(dir, "a")
		touch(t, a, "v1")
		w := New(Options{NoNotify: true, Steady: 2 * time.Second})
		w.Add(a)
		touch(t, a, "")

		// First Sync holds stateBusy inside steady.
		c1, cancel1 := context.WithCancel(context.Background())
		done1 := make(chan struct{})
		go func() {
			defer close(done1)
			_, _ = w.Sync(c1)
		}()
		waitUntil(t, 2*time.Second, "watcher stateBusy", func() bool {
			w.runMu.Lock()
			defer w.runMu.Unlock()
			return w.state == stateBusy
		})

		c2, cancel2 := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel2()
		if _, err := w.Sync(c2); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("second Sync err = %v, want DeadlineExceeded", err)
		}
		cancel1()
		<-done1
	})

	t.Run("askRun_canceled", func(t *testing.T) {
		dir := t.TempDir()
		src := newFakeSource()
		inFull := make(chan struct{})
		releaseFull := make(chan struct{})
		w := New(Options{Settle: Disabled, Sweep: Disabled})
		withFake(w, src)
		w.onFull = func() {
			close(inFull)
			<-releaseFull
		}
		w.Add(dir)
		_ = start(t, w)
		<-src.dirs

		// Block Run inside onFull so askRun cannot deliver on w.syncs.
		w.Rescan()
		<-inFull
		c, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		if _, err := w.Sync(c); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("askRun Sync err = %v, want DeadlineExceeded", err)
		}
		close(releaseFull)
	})

	t.Run("changes_canceled_mid_stat", func(t *testing.T) {
		dir := t.TempDir()
		seen := make([]seenStamp, 130)
		for i := range seen {
			seen[i] = seenStamp{path: filepath.Join(dir, fmt.Sprintf("f%d", i))}
		}
		w := New(Options{NoNotify: true})
		c, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := w.changes(c, seen); !errors.Is(err, context.Canceled) {
			t.Fatalf("changes(canceled) err = %v, want context.Canceled", err)
		}
	})
}

// Watching a root whose ancestor path contains an ignored segment (e.g.
// $TMP/node_modules/mypkg) with DefaultIgnore() still reports changes inside
// mypkg while ignoring mypkg/node_modules/... for both Sync and Run.
func TestWatcherIgnoredAncestorRoot(t *testing.T) {
	base := t.TempDir()
	pkg := filepath.Join(base, "node_modules", "mypkg")
	mkfiles(t, pkg, map[string]string{
		"src/main.go":         "package main\n",
		"node_modules/d/x.js": "x\n",
	})
	mainGo := filepath.Join(pkg, "src", "main.go")
	nestedIgnored := filepath.Join(pkg, "node_modules", "d", "x.js")

	// Idle Sync mode.
	wSync := New(Options{NoNotify: true, Recursive: true, Ignore: DefaultIgnore(), Steady: -1})
	wSync.Add(pkg)
	// pkg, pkg/src, pkg/src/main.go (pkg/node_modules/... is ignored).
	if wSync.Len() != 3 {
		t.Fatalf("Sync watcher Len = %d, want 3", wSync.Len())
	}
	touch(t, mainGo, "package main // sync\n")
	touch(t, nestedIgnored, "y\n")
	if got := mustSync(t, wSync).Changes; !slices.Equal(got, []Event{ev(Write, mainGo)}) {
		t.Fatalf("Sync got %v, want Write(%s)", got, mainGo)
	}

	// Active Run mode (notified with Rescan disabled + polling).
	forBoth(t, func(t *testing.T, poll bool) {
		o := testOptions(t, poll)
		o.Recursive = true
		o.Ignore = DefaultIgnore()
		if !poll {
			o.Sweep = Disabled
		}
		w := New(o)
		w.Add(pkg)
		out := start(t, w)

		added := filepath.Join(pkg, "src", "new.go")
		write(t, added, "package main\n")
		expect(t, out, "new file under ignored-ancestor root", ev(Create, added))

		write(t, nestedIgnored, "z\n")
		write(t, filepath.Join(pkg, "node_modules", "d", "new.js"), "n\n")
		none(t, out, "nested node_modules below root")

		remove(t, added)
		expect(t, out, "removed file under ignored-ancestor root", ev(Remove, added))
	})
}

// Watching a symlinked directory root receives OS notifications for edits
// inside the link target without relying on periodic rescans.
func TestWatcherSymlinkRootNotifications(t *testing.T) {
	base := t.TempDir()
	realDir := filepath.Join(base, "real")
	linkDir := filepath.Join(base, "link")
	mkfiles(t, realDir, map[string]string{"a.txt": "v1"})
	if err := os.Symlink(realDir, linkDir); err != nil {
		if runtime.GOOS == "windows" {
			t.Skipf("symlinks unavailable on windows: %v", err)
		}
		t.Fatal(err)
	}

	o := testOptions(t, false)
	o.Recursive = true
	o.Sweep = Disabled // must wake purely from OS notifications
	w := New(o)
	w.Add(linkDir)
	out := start(t, w)

	a := filepath.Join(linkDir, "a.txt")
	write(t, a, "v2")
	expect(t, out, "edit inside symlinked root", ev(Write, a))

	sub := filepath.Join(linkDir, "sub")
	b := filepath.Join(sub, "b.txt")
	mkdir(t, sub)
	write(t, b, "hello")
	expect(t, out, "create below symlinked root", dirEv(Create, sub), ev(Create, b))
}

type parentWatchCall struct {
	entryDirs  []string
	parentDirs []string
}

type mockParentSource struct {
	*fakeSource
	calls chan parentWatchCall
}

func (m *mockParentSource) watchWithParents(dirs, parents []string) error {
	m.calls <- parentWatchCall{
		entryDirs:  slices.Clone(dirs),
		parentDirs: slices.Clone(parents),
	}
	return nil
}

// Watcher splits entry directories from root-parent directories when the
// source implements parentWatcher.
func TestWatcherParentWatcherSeparation(t *testing.T) {
	base := t.TempDir()
	mkfiles(t, base, map[string]string{
		"sub/a.txt":   "a",
		"other/b.txt": "b",
	})
	sub := filepath.Join(base, "sub")
	other := filepath.Join(base, "other")
	bFile := filepath.Join(other, "b.txt")

	src := &mockParentSource{
		fakeSource: newFakeSource(),
		calls:      make(chan parentWatchCall, 16),
	}
	w := New(Options{Recursive: true, Settle: Disabled, Sweep: Disabled})
	w.newSource = func(bool, func(string) bool) (source, error) { return src, nil }
	w.Add(sub, bFile)
	_ = start(t, w)

	got := <-src.calls
	wantEntries := []string{sub}
	wantParents := []string{base, other}
	slices.Sort(wantParents)
	if !slices.Equal(got.entryDirs, wantEntries) || !slices.Equal(got.parentDirs, wantParents) {
		t.Fatalf("initial watchWithParents = entries:%v parents:%v, want entries:%v parents:%v",
			got.entryDirs, got.parentDirs, wantEntries, wantParents)
	}

	// Adding base recursively promotes base and other into entryDirs; only
	// base's parent remains in parentDirs.
	w.Add(base)
	got = <-src.calls
	wantEntries = []string{base, other, sub}
	slices.Sort(wantEntries)
	wantParents = []string{filepath.Dir(base)}
	if !slices.Equal(got.entryDirs, wantEntries) || !slices.Equal(got.parentDirs, wantParents) {
		t.Fatalf("after Add(base) watchWithParents = entries:%v parents:%v, want entries:%v parents:%v",
			got.entryDirs, got.parentDirs, wantEntries, wantParents)
	}
}

// A file created in a freshly added directory within the same coarse
// filesystem mtime tick is still discovered by polling once racyDirWindow passes.
func TestPollingSameTickDirCreate(t *testing.T) {
	dir := t.TempDir()
	fi, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	w := New(Options{NoNotify: true, Poll: 25 * time.Millisecond, Steady: -1})
	w.Add(dir)
	out := start(t, w)

	x := filepath.Join(dir, "x")
	write(t, x, "hello")
	// Simulate coarse filesystem mtime tick: directory mtime did not advance.
	if err := os.Chtimes(dir, fi.ModTime(), fi.ModTime()); err != nil {
		t.Fatal(err)
	}
	expect(t, out, "same-tick file creation in polling mode", ev(Create, x))
}
