package fswatch

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"
)

// runTree runs tree until the test ends, handing on what it reports.
func runTree(t *testing.T, tree *Tree) <-chan TreeBatch {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan TreeBatch, 16)
	ready := tree.Ready()
	done := make(chan error, 1)
	go func() { done <- tree.Run(ctx, out) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	})
	select {
	case <-ready:
	case err := <-done:
		t.Fatalf("Run exited before ready: %v", err)
	}
	return out
}

// told waits for a batch naming root, failing past a while.
func told(t *testing.T, out <-chan TreeBatch, root string) TreeBatch {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		select {
		case b := <-out:
			if slices.Contains(b.Dirs, root) {
				return b
			}
		case <-deadline:
			t.Fatalf("no change told below %s", root)
		}
	}
}

// settled waits until nothing more is told of what was done before: a
// write and a change of its times may be told apart.
func settled(out <-chan TreeBatch) {
	quiet := time.NewTimer(500 * time.Millisecond)
	defer quiet.Stop()
	for {
		select {
		case <-out:
			quiet.Reset(500 * time.Millisecond)
		case <-quiet.C:
			return
		}
	}
}

// treeQuiet fails if anything is told for a while.
func treeQuiet(t *testing.T, out <-chan TreeBatch) {
	t.Helper()
	select {
	case b := <-out:
		t.Fatalf("told of %v", b.Dirs)
	case <-time.After(time.Second):
	}
}

func requireNativeTreeNotify(t *testing.T) {
	t.Helper()
	switch runtime.GOOS {
	case "darwin", "linux", "windows", "freebsd", "openbsd", "netbsd", "dragonfly":
	default:
		t.Skipf("native tree notifications are not supported on %s (ErrUnwatched by contract)", runtime.GOOS)
	}
}

// A change deep in a tree is told as a change below its root; one below
// an ignored directory is not; and Set moves the watch.
func TestTreeTellsOfChangesBelow(t *testing.T) {
	requireNativeTreeNotify(t)
	a, b := t.TempDir(), t.TempDir()
	mkfiles(t, a, map[string]string{"src/deep/x.go": "x", "node_modules/m/i.js": "i"})
	mkfiles(t, b, map[string]string{"y.go": "y"})
	tree := NewTree(TreeOptions{Ignore: DefaultIgnore(), Settle: 50 * time.Millisecond})
	rewatched := make(chan []string, 8)
	tree.onRewatch = func(roots []string) {
		select {
		case rewatched <- roots:
		default:
		}
	}
	waitRewatch := func(want ...string) {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case got := <-rewatched:
				if slices.Equal(got, want) {
					return
				}
			case <-deadline:
				t.Fatalf("rewatch did not reach %v", want)
			}
		}
	}
	tree.Add(a)
	out := runTree(t, tree)
	waitRewatch(a)

	touch(t, filepath.Join(a, "src", "deep", "x.go"), "changed")
	got := told(t, out, a)
	if got.At.IsZero() {
		t.Error("TreeBatch.At is zero")
	}
	if got.Lost {
		t.Error("TreeBatch.Lost = true on normal change")
	}
	settled(out)

	touch(t, filepath.Join(a, "node_modules", "m", "i.js"), "changed")
	treeQuiet(t, out)

	tree.Set([]string{b})
	waitRewatch(b)
	touch(t, filepath.Join(b, "y.go"), "changed")
	told(t, out, b)
	settled(out)
	touch(t, filepath.Join(a, "src", "deep", "x.go"), "again")
	treeQuiet(t, out)
}

// On Linux a Tree watches each directory, and gives up past MaxDirs:
// the caller is told to look for itself.
func TestTreePastItsDirectoriesIsUnwatched(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("only inotify watches a directory at a time")
	}
	root := t.TempDir()
	files := map[string]string{}
	for i := range 10 {
		files[fmt.Sprintf("d%d/f", i)] = "f"
	}
	mkfiles(t, root, files)
	tree := NewTree(TreeOptions{MaxDirs: 5})
	tree.Set([]string{root})
	if err := tree.Run(context.Background(), make(chan TreeBatch)); !errors.Is(err, ErrUnwatched) {
		t.Fatalf("Run: %v, want ErrUnwatched", err)
	}
}

// What a Tree costs does not grow with the files below it: it keeps no
// path, so a tree of many files starts as fast as one of few.
func TestTreeKeepsNoPath(t *testing.T) {
	requireNativeTreeNotify(t)
	root := t.TempDir()
	files := map[string]string{}
	for i := range 2000 {
		files[fmt.Sprintf("d%d/f%d", i%50, i)] = "f"
	}
	mkfiles(t, root, files)
	tree := NewTree(TreeOptions{})
	tree.Add(root)
	out := runTree(t, tree)
	touch(t, filepath.Join(root, "d1", "f1"), "changed")
	told(t, out, root)
	if tree.Len() != 1 {
		t.Fatalf("Len = %d, want 1", tree.Len())
	}
}

func TestTreeRootOfNestedAndClean(t *testing.T) {
	p := filepath.FromSlash
	tree := NewTree(TreeOptions{
		Ignore: IgnoreFunc(func(path string, isDir bool) bool {
			return isDir && filepath.Base(path) == "build"
		}),
	})
	roots := []string{p("/work"), p("/work/build")}

	// Nested explicitly watched root inside an ignored dir name matches longest root.
	if r, ok := tree.rootOf(roots, p("/work/build//out.txt")); !ok || r != p("/work/build") {
		t.Fatalf("rootOf nested = (%q, %v), want (%q, true)", r, ok, p("/work/build"))
	}
	// Ignored subdir below /work without its own root is still ignored.
	if r, ok := tree.rootOf(roots, p("/work/sub/build/out.txt")); ok {
		t.Fatalf("rootOf ignored = (%q, %v), want false", r, ok)
	}
	if _, ok := tree.rootOf(roots, ""); ok {
		t.Fatal("rootOf empty path matched")
	}

	// Real directory leaf matching isDir ignore rule is ignored too.
	dir := t.TempDir()
	build := filepath.Join(dir, "build")
	mkdir(t, build)
	if r, ok := tree.rootOf([]string{dir}, build); ok {
		t.Fatalf("rootOf ignored dir leaf = (%q, %v), want false", r, ok)
	}
}

func TestTreeAddRemoveLen(t *testing.T) {
	tree := NewTree(TreeOptions{})
	tree.Add("", "/a", "/b", "/a/")
	if tree.Len() != 2 {
		t.Fatalf("Len = %d, want 2", tree.Len())
	}
	tree.Remove("", "/a")
	if tree.Len() != 1 {
		t.Fatalf("Len after Remove = %d, want 1", tree.Len())
	}
}

func TestTreeRelativePath(t *testing.T) {
	dir := t.TempDir()
	mkfiles(t, dir, map[string]string{"sub/a.go": "a"})
	t.Chdir(dir)

	tree := NewTree(TreeOptions{Settle: 50 * time.Millisecond})
	tree.Add(".")
	out := runTree(t, tree)

	touch(t, filepath.Join("sub", "a.go"), "changed")
	told(t, out, ".")
}

func TestTreeNegativeSettleLostAndReady(t *testing.T) {
	work := filepath.FromSlash("/work")
	src := newFakeSource()
	tree := NewTree(TreeOptions{Settle: -1})
	tree.newSource = func(bool, func(string) bool) (source, error) { return src, nil }
	tree.Add(work)

	out := runTree(t, tree)
	<-src.dirs

	src.lost()
	select {
	case b := <-out:
		if !b.Lost || !slices.Equal(b.Dirs, []string{work}) || b.At.IsZero() {
			t.Fatalf("lost batch = %+v, want Lost=true Dirs=[%s]", b, work)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no batch received")
	}

	// Early failure still closes Ready so callers never deadlock.
	bad := NewTree(TreeOptions{})
	bad.newSource = func(bool, func(string) bool) (source, error) { return nil, errors.New("no notify") }
	ready := bad.Ready()
	if err := bad.Run(context.Background(), make(chan TreeBatch)); !errors.Is(err, ErrUnwatched) {
		t.Fatalf("Run err = %v, want ErrUnwatched", err)
	}
	select {
	case <-ready:
	default:
		t.Fatal("Ready was not closed on Run error")
	}
}

func TestTreeGitIgnoreAutoReset(t *testing.T) {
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
	})
	ig := mustNewIgnore(t, IgnoreOptions{Patterns: []string{".git"}, Git: true})
	src := newFakeSource()
	tree := NewTree(TreeOptions{Ignore: ig, Settle: -1})
	tree.newSource = func(bool, func(string) bool) (source, error) { return src, nil }
	tree.Add(root)
	out := runTree(t, tree)
	<-src.dirs

	// Initially ignored: does not wake tree.
	genFile := filepath.Join(root, "generated", "g.go")
	src.push(genFile)
	select {
	case b := <-out:
		t.Fatalf("ignored file woke tree: %+v", b)
	case <-time.After(100 * time.Millisecond):
	}

	// Update .gitignore on disk and notify: Tree resets *Ignore automatically.
	touch(t, filepath.Join(root, ".gitignore"), "")
	src.push(filepath.Join(root, ".gitignore"))
	told(t, out, root)
	<-src.dirs // rewatch triggered

	// Now generated/g.go is no longer ignored and wakes tree immediately.
	src.push(genFile)
	told(t, out, root)
}

func TestTreeRootOfDotAndChild(t *testing.T) {
	tree := NewTree(TreeOptions{})
	for _, roots := range [][]string{{".", "a"}, {"a", "."}} {
		if r, ok := tree.rootOf(roots, filepath.Join("a", "file.go")); !ok || r != "a" {
			t.Errorf("rootOf(%v, a/file.go) = (%q, %v), want (\"a\", true)", roots, r, ok)
		}
		if r, ok := tree.rootOf(roots, filepath.Join("b", "file.go")); !ok || r != "." {
			t.Errorf("rootOf(%v, b/file.go) = (%q, %v), want (\".\", true)", roots, r, ok)
		}
	}
}

func TestTreeRewatchPrunesPending(t *testing.T) {
	a := filepath.FromSlash("/a")
	b := filepath.FromSlash("/b")
	src := newFakeSource()
	tree := NewTree(TreeOptions{Settle: -1})
	tree.newSource = func(bool, func(string) bool) (source, error) { return src, nil }
	rewatched := make(chan []string, 8)
	tree.onRewatch = func(roots []string) { rewatched <- roots }
	tree.Add(a)

	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan TreeBatch) // unbuffered so pending stays queued
	done := make(chan error, 1)
	go func() { done <- tree.Run(ctx, out) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	})
	<-tree.Ready()
	<-src.dirs
	<-rewatched

	// Trigger lost event on /a while nobody receives on out.
	src.lost()
	// Give treeLoop a moment to settle /a into l.pending, then switch roots to /b.
	time.Sleep(20 * time.Millisecond)
	tree.Set([]string{b})
	<-src.dirs
	<-rewatched

	// /a was pruned (and Lost reset because pending became empty); a normal
	// event under /b must report only /b with Lost=false.
	src.push(filepath.Join(b, "file.go"))
	select {
	case got := <-out:
		if !slices.Equal(got.Dirs, []string{b}) || got.Lost {
			t.Fatalf("batch = %+v, want Dirs=[%s] Lost=false", got, b)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no batch received for /b")
	}
}

func TestTreeValidatesRoots(t *testing.T) {
	dir := t.TempDir()
	missing := filepath.Join(dir, "does-not-exist")
	tree := NewTree(TreeOptions{})
	tree.Add(missing)
	if err := tree.Run(context.Background(), make(chan TreeBatch)); !errors.Is(err, ErrUnwatched) {
		t.Fatalf("missing root Run err = %v, want ErrUnwatched", err)
	}

	file := filepath.Join(dir, "plain.txt")
	touch(t, file, "hello")
	tree2 := NewTree(TreeOptions{})
	tree2.Add(file)
	if err := tree2.Run(context.Background(), make(chan TreeBatch)); !errors.Is(err, ErrUnwatched) {
		t.Fatalf("file root Run err = %v, want ErrUnwatched", err)
	}
}

func TestTreeLostEmptyRootsAndGitIgnoreFiltering(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("no git")
	}
	root := t.TempDir()
	if out, err := exec.Command("git", "-C", root, "init", "-q").CombinedOutput(); err != nil {
		t.Fatalf("git init: %v\n%s", err, out)
	}
	mkfiles(t, root, map[string]string{
		".gitignore":                  "ignored.txt\n",
		"node_modules/pkg/.gitignore": "x\n",
	})
	ig := mustNewIgnore(t, IgnoreOptions{Defaults: true, Git: true})
	src := newFakeSource()
	tree := NewTree(TreeOptions{Ignore: ig, Settle: -1})
	tree.newSource = func(bool, func(string) bool) (source, error) { return src, nil }

	// Start with no roots: lost events must not stick l.lost=true.
	out := runTree(t, tree)
	<-src.dirs
	src.lost()
	<-src.dirs // lost resets git *Ignore and rewatches

	tree.Add(root)
	<-src.dirs

	// Normal change after empty-roots lost event must have Lost=false.
	src.push(filepath.Join(root, "main.go"))
	b := told(t, out, root)
	if b.Lost {
		t.Fatalf("batch after empty-roots lost had Lost=true: %+v", b)
	}

	// .gitignore inside node_modules or outside roots must NOT reset *Ignore or rewatch.
	genBefore := ig.generation()
	src.push(filepath.Join(root, "node_modules", "pkg", ".gitignore"))
	src.push(filepath.Join(t.TempDir(), ".gitignore"))
	src.push(filepath.Join(root, "after.go"))
	told(t, out, root)
	if ig.generation() != genBefore {
		t.Fatalf("ig.generation changed from %d to %d on ignored/unrelated .gitignore", genBefore, ig.generation())
	}
	select {
	case dirs := <-src.dirs:
		t.Fatalf("unexpected rewatch %v on ignored/unrelated .gitignore", dirs)
	default:
	}

	// Lost event with active roots resets *Ignore and rewatches.
	src.lost()
	<-src.dirs
	if ig.generation() <= genBefore {
		t.Fatalf("ig.generation did not increment on lost event: %d", ig.generation())
	}
	b = told(t, out, root)
	if !b.Lost {
		t.Fatalf("expected Lost=true batch, got %+v", b)
	}

	// External Ignore.Reset() wakes Tree.Run and triggers rewatch.
	ig.Reset()
	select {
	case <-src.dirs:
	case <-time.After(2 * time.Second):
		t.Fatal("external Ignore.Reset() did not trigger Tree rewatch")
	}
}

// Watching a Tree root whose ancestor path contains an ignored segment (e.g.
// $TMP/node_modules/mypkg) with DefaultIgnore() still reports changes inside
// mypkg while ignoring mypkg/node_modules/...
func TestTreeIgnoredAncestorRoot(t *testing.T) {
	base := t.TempDir()
	pkg := filepath.Join(base, "node_modules", "mypkg")
	mkfiles(t, pkg, map[string]string{
		"src/main.go":         "package main\n",
		"node_modules/d/x.js": "x\n",
	})

	tree := NewTree(TreeOptions{Ignore: DefaultIgnore(), Settle: 50 * time.Millisecond})
	tree.Add(pkg)
	out := runTree(t, tree)

	touch(t, filepath.Join(pkg, "src", "main.go"), "package main // updated\n")
	told(t, out, pkg)
	settled(out)

	touch(t, filepath.Join(pkg, "node_modules", "d", "x.js"), "ignored\n")
	treeQuiet(t, out)
}

func TestTreeGitIgnoreAffectsRelativeRoot(t *testing.T) {
	dir := t.TempDir()
	mkfiles(t, dir, map[string]string{
		".gitignore":       "*.log\n",
		"build/.gitignore": "*.o\n",
		"sub/.gitignore":   "*.tmp\n",
	})
	t.Chdir(dir)

	ig := mustNewIgnore(t, IgnoreOptions{Defaults: true, Dirs: []string{"build"}, Git: true})
	tree := NewTree(TreeOptions{Ignore: ig})
	roots := []string{"."}

	if !tree.gitIgnoreAffects(ig, roots, ".gitignore") {
		t.Error("gitIgnoreAffects(., .gitignore) = false, want true")
	}
	if !tree.gitIgnoreAffects(ig, roots, filepath.Join("sub", ".gitignore")) {
		t.Error("gitIgnoreAffects(., sub/.gitignore) = false, want true")
	}
	if tree.gitIgnoreAffects(ig, roots, filepath.Join("build", ".gitignore")) {
		t.Error("gitIgnoreAffects(., build/.gitignore) = true, want false (excluded by Dirs)")
	}
	if tree.gitIgnoreAffects(ig, roots, filepath.Join("node_modules", "pkg", ".gitignore")) {
		t.Error("gitIgnoreAffects(., node_modules/pkg/.gitignore) = true, want false")
	}
}
