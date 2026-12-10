package fswatch

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestReadRegularEdgeCases(t *testing.T) {
	dir := t.TempDir()

	// Empty file.
	empty := filepath.Join(dir, "empty")
	if err := os.WriteFile(empty, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(empty)
	if err != nil {
		t.Fatal(err)
	}
	got, err := readRegular(f, 0, 0)
	f.Close()
	if err != nil || len(got) != 0 || got == nil {
		t.Fatalf("readRegular(empty, 0) = (%#v, %v), want empty non-nil slice, nil", got, err)
	}

	// Non-empty file tested with various size hints: 0 (virtual/grown), smaller,
	// exact, larger (truncated), negative, and MaxInt64 (bogus huge hint).
	payload := bytes.Repeat([]byte("abcdefghij"), 200) // 2000 bytes (> 512 initial cap)
	p := filepath.Join(dir, "data.bin")
	if err := os.WriteFile(p, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	for _, hint := range []int64{-1, 0, 10, int64(len(payload)), int64(len(payload)) + 4096, math.MaxInt64} {
		f, err := os.Open(p)
		if err != nil {
			t.Fatal(err)
		}
		got, err := readRegular(f, hint, 0)
		f.Close()
		if err != nil {
			t.Fatalf("readRegular(hint=%d): %v", hint, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("readRegular(hint=%d): len=%d, want %d", hint, len(got), len(payload))
		}
	}
}

func TestPatternSetParityWithPathMatch(t *testing.T) {
	patterns := append(DefaultPatterns(),
		"*",
		"literal",
		"pre*",
		"*suf",
		"pre*suf",
		"a*b*c",
		"file?.go",
		"temp[0-9].txt",
		"neg[!a-z].log",
		`\*escaped`,
		`a\b`,
		"a/b",
		"",
	)

	elems := []string{
		"",
		".git",
		".gitignore",
		"node_modules",
		"4913",
		"main.go",
		"main.go~",
		".#lock",
		"#",
		"##",
		"#auto#",
		"foo.swp",
		"foo___jb_tmp___",
		"literal",
		"pre",
		"prefix",
		"suf",
		"mysuf",
		"presuf",
		"preXsuf",
		"preXY",
		"a1b2c",
		"file1.go",
		"file12.go",
		"temp5.txt",
		"neg1.log",
		"nega.log",
		"*escaped",
		"ab",
		"a\xffb",
		"pre\xff",
	}

	// Test both full set (with "*") and set without "*" so non-matches are exercised.
	for _, subset := range [][]string{patterns, patterns[1:]} {
		ps := compilePatterns(subset)
		ref := func(el string) bool {
			if el == "" {
				return false
			}
			for _, pat := range subset {
				if ok, _ := path.Match(pat, el); ok {
					return true
				}
			}
			return false
		}
		for _, el := range elems {
			got := ps.matchElement(el)
			want := ref(el)
			if got != want {
				t.Errorf("matchElement(%q) = %v, want %v (patterns=%v)", el, got, want, subset)
			}
		}
	}

	// Path-level matching with DefaultPatterns.
	defPS := compilePatterns(DefaultPatterns())
	paths := []string{
		"",
		"a/b/c.go",
		"a/node_modules/x.js",
		"a/.git/HEAD",
		"a/#autosave#",
		"a/#/file.go",
		"a/file.swp",
	}
	for _, p := range paths {
		got := defPS.matchPath(p)
		want := false
		// Compute reference by splitting on '/'.
		start := 0
		for i := 0; i <= len(p); i++ {
			if i < len(p) && p[i] != '/' && p[i] != filepath.Separator {
				continue
			}
			if el := p[start:i]; el != "" {
				for _, pat := range DefaultPatterns() {
					if ok, _ := path.Match(pat, el); ok {
						want = true
					}
				}
			}
			start = i + 1
		}
		if got != want {
			t.Errorf("matchPath(%q) = %v, want %v", p, got, want)
		}
	}
}

func TestScanDirHighIgnoreRetainsNilEntries(t *testing.T) {
	dir := t.TempDir()
	for i := range 256 {
		p := filepath.Join(dir, fmt.Sprintf("tmp%03d.swp", i))
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// Built-in *Ignore (non-git).
	w := New(Options{NoNotify: true, Ignore: DefaultIgnore()})
	w.Add(dir)
	w.mu.Lock()
	ents, listed := w.entries[dir]
	w.mu.Unlock()
	if !listed || ents != nil {
		t.Fatalf("all-ignored dir: listed=%v ents=%v, want listed=true ents=nil", listed, ents)
	}

	// Creating a non-ignored file later is still detected on rescan/sync.
	keep := filepath.Join(dir, "keep.go")
	if err := os.WriteFile(keep, []byte("package p\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	b := w.check(true, nil)
	if len(b.Changes) != 1 || b.Changes[0].Path != keep || b.Changes[0].Op != Create {
		t.Fatalf("check after create in nil-entries dir = %v, want Create %s", b.Changes, keep)
	}

	// Custom Ignorer returning true for all entries also yields nil map.
	wCustom := New(Options{
		NoNotify: true,
		Ignore:   IgnoreFunc(func(string, bool) bool { return true }),
	})
	res := wCustom.scanDir(dir, dir)
	if res.err != nil || res.entries != nil {
		t.Fatalf("custom all-ignored scanDir = %+v, want nil entries", res)
	}
}

func TestBatchMergeTwoPointerAndUnsortedFallback(t *testing.T) {
	t0 := time.Now()
	t1 := t0.Add(time.Second)

	// Sorted two-pointer path: non-aliasing of o.Changes, earliest At, and then() rules.
	b := Batch{
		At: t1,
		Changes: []Event{
			ev(Create, "a"),
			{Path: "b", Op: Write, Same: true},
			ev(Remove, "c"),
			ev(Write, "e"),
		},
	}
	oOrig := []Event{
		ev(Remove, "a"),                    // Create+Remove -> cancel
		{Path: "b", Op: Write, Same: true}, // Write(Same)+Write(Same) -> Write(Same)
		ev(Create, "c"),                    // Remove+Create(file) -> Write
		ev(Create, "d"),                    // inserted in sorted order
	}
	o := Batch{At: t0, Changes: slices.Clone(oOrig)}
	b.merge(o)

	if !b.At.Equal(t0) {
		t.Fatalf("b.At = %v, want earliest %v", b.At, t0)
	}
	want := []Event{
		{Path: "b", Op: Write, Same: true},
		ev(Write, "c"),
		ev(Create, "d"),
		ev(Write, "e"),
	}
	if !slices.Equal(b.Changes, want) {
		t.Fatalf("sorted merge = %v, want %v", b.Changes, want)
	}
	// Mutating b.Changes must not alias o.Changes.
	b.Changes[2].Path = "mutated"
	if !slices.Equal(o.Changes, oOrig) {
		t.Fatalf("o.Changes was mutated: %v", o.Changes)
	}

	// Empty destination clones o.Changes without aliasing.
	var empty Batch
	empty.merge(o)
	empty.Changes[0].Path = "changed"
	if o.Changes[0].Path != "a" {
		t.Fatalf("empty merge aliased o.Changes")
	}

	// Unsorted fallback path.
	u := Batch{At: t1, Changes: []Event{ev(Write, "z"), ev(Create, "a")}}
	u.merge(Batch{At: t0, Changes: []Event{ev(Remove, "a"), ev(Create, "m")}})
	wantU := []Event{ev(Create, "m"), ev(Write, "z")}
	if !slices.Equal(u.Changes, wantU) || !u.At.Equal(t0) {
		t.Fatalf("unsorted merge = (%v, %v), want (%v, %v)", u.Changes, u.At, wantU, t0)
	}
}

func TestRootLookupEdgeCases(t *testing.T) {
	refBest := func(roots []string, p string) string {
		best := ""
		for _, r := range roots {
			if within(r, p) && (best == "" || (r != best && within(best, r))) {
				best = r
			}
		}
		return best
	}

	rootSets := [][]string{
		nil,
		{filepath.FromSlash("/a")},
		{filepath.FromSlash("/"), filepath.FromSlash("/a"), filepath.FromSlash("/a/b")},
		{
			filepath.FromSlash("/"),
			filepath.FromSlash("/a"),
			filepath.FromSlash("/a/b"),
			filepath.FromSlash("/a/bc"),
			filepath.FromSlash("/x/y"),
			".",
			"..",
			filepath.FromSlash("rel/sub"),
		},
	}

	probes := []string{
		"",
		filepath.FromSlash("/"),
		filepath.FromSlash("/a"),
		filepath.FromSlash("/a/file.go"),
		filepath.FromSlash("/a/b"),
		filepath.FromSlash("/a/b/c/d.go"),
		filepath.FromSlash("/a/bc/d.go"),
		filepath.FromSlash("/a/bcd/e.go"),
		filepath.FromSlash("/other/file.go"),
		".",
		"file.go",
		filepath.FromSlash("rel/file.go"),
		filepath.FromSlash("rel/sub/file.go"),
		"..",
		filepath.FromSlash("../sibling/file.go"),
	}

	for _, rs := range rootSets {
		sorted := slices.Clone(rs)
		slices.Sort(sorted)
		sorted = slices.Compact(sorted)

		w := New(Options{NoNotify: true})
		w.mu.Lock()
		for _, r := range sorted {
			w.roots[r] = true
		}
		for _, p := range probes {
			want := refBest(sorted, p)
			gotW := w.rootForLocked(p)
			if gotW != want {
				t.Errorf("rootForLocked(roots=%v, p=%q) = %q, want %q", sorted, p, gotW, want)
			}
			gotT := bestRoot(sorted, p)
			if gotT != want {
				t.Errorf("bestRoot(roots=%v, p=%q) = %q, want %q", sorted, p, gotT, want)
			}
		}
		w.mu.Unlock()
	}
}

func TestTreeRootOfZeroAllocAndIgnoreParity(t *testing.T) {
	dir := t.TempDir()
	sub := filepath.Join(dir, "a", "b")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(sub, "main.go")
	if err := os.WriteFile(file, []byte("package p\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Nil Ignore: 0 allocs.
	tNil := NewTree(TreeOptions{})
	roots := []string{dir}
	if allocs := testing.AllocsPerRun(100, func() {
		r, ok := tNil.rootOf(roots, file)
		if !ok || r != dir {
			t.Fatalf("rootOf = (%q, %v)", r, ok)
		}
	}); allocs != 0 {
		t.Errorf("Tree.rootOf(nil Ignore) allocs = %.1f, want 0", allocs)
	}

	// DefaultIgnore: 0 allocs and filters ignored intermediate dirs/files.
	tDef := NewTree(TreeOptions{Ignore: DefaultIgnore()})
	if allocs := testing.AllocsPerRun(100, func() {
		r, ok := tDef.rootOf(roots, file)
		if !ok || r != dir {
			t.Fatalf("rootOf = (%q, %v)", r, ok)
		}
	}); allocs != 0 {
		t.Errorf("Tree.rootOf(DefaultIgnore) allocs = %.1f, want 0", allocs)
	}
	if _, ok := tDef.rootOf(roots, filepath.Join(dir, "node_modules", "pkg", "index.js")); ok {
		t.Errorf("expected node_modules path to be ignored")
	}

	// Custom Ignorer: receives each intermediate directory with isDir=true,
	// and the leaf with its actual isDir status.
	type call struct {
		path  string
		isDir bool
	}
	var calls []call
	tCustom := NewTree(TreeOptions{
		Ignore: IgnoreFunc(func(p string, isDir bool) bool {
			calls = append(calls, call{p, isDir})
			return false
		}),
	})
	if r, ok := tCustom.rootOf(roots, file); !ok || r != dir {
		t.Fatalf("custom rootOf = (%q, %v)", r, ok)
	}
	wantCalls := []call{
		{filepath.Join(dir, "a"), true},
		{filepath.Join(dir, "a", "b"), true},
		{file, false},
	}
	if !slices.Equal(calls, wantCalls) {
		t.Fatalf("custom Ignorer calls = %+v, want %+v", calls, wantCalls)
	}

	// Relative root "." also slices intermediate segments cleanly.
	calls = nil
	if r, ok := tCustom.rootOf([]string{"."}, filepath.Join("x", "y", "z.go")); !ok || r != "." {
		t.Fatalf("dot rootOf = (%q, %v)", r, ok)
	}
	wantDot := []call{
		{"x", true},
		{filepath.Join("x", "y"), true},
		{filepath.Join("x", "y", "z.go"), false},
	}
	if !slices.Equal(calls, wantDot) {
		t.Fatalf("dot Ignorer calls = %+v, want %+v", calls, wantDot)
	}
}

func TestScannedReleasedOnCompact(t *testing.T) {
	dir := t.TempDir()
	// Create > compactBelow (4096) virtual root paths (non-existent roots are
	// fast to register without creating 4,096 files on disk).
	paths := make([]string, compactBelow+64)
	for i := range paths {
		paths[i] = filepath.Join(dir, fmt.Sprintf("missing-%04d", i))
	}
	w := New(Options{NoNotify: true})
	w.Set(paths)
	w.check(false, nil)

	w.mu.Lock()
	beforeCap := cap(w.scanned)
	w.mu.Unlock()
	if beforeCap < compactBelow {
		t.Fatalf("cap(w.scanned) before compact = %d, want >= %d", beforeCap, compactBelow)
	}

	w.Set(nil)
	w.mu.Lock()
	afterCap := cap(w.scanned)
	w.mu.Unlock()
	if afterCap != 0 {
		t.Fatalf("cap(w.scanned) after Set(nil) = %d, want 0", afterCap)
	}
}

func TestBatchedGitScanMultiSubdirAndNestedRepo(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("no git")
	}
	base := t.TempDir()
	repo := filepath.Join(base, "repo")
	outside := filepath.Join(base, "outside")
	nested := filepath.Join(repo, "nested")

	for _, d := range []string{repo, outside, nested} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, r := range []string{repo, nested} {
		if out, err := exec.Command("git", "-C", r, "init", "-q").CombinedOutput(); err != nil {
			t.Fatalf("git init %s: %v\n%s", r, err, out)
		}
	}

	// Main repo ignores *.log and gen/ (directory-only), except !keep.log.
	if err := os.WriteFile(filepath.Join(repo, ".gitignore"), []byte("*.log\n!keep.log\ngen/\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Nested repo ignores *.tmp.
	if err := os.WriteFile(filepath.Join(nested, ".gitignore"), []byte("*.tmp\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	for i := range 8 {
		sub := filepath.Join(repo, fmt.Sprintf("pkg%d", i))
		gen := filepath.Join(sub, "gen")
		if err := os.MkdirAll(gen, 0o755); err != nil {
			t.Fatal(err)
		}
		mkfiles(t, sub, map[string]string{
			"main.go":  "package p\n",
			"drop.log": "ignored\n",
			"keep.log": "kept\n",
			"gen/x.go": "ignored dir\n",
		})
	}
	mkfiles(t, nested, map[string]string{
		"ok.go":   "package n\n",
		"bad.tmp": "ignored by nested\n",
	})
	mkfiles(t, outside, map[string]string{
		"ok.go":   "package o\n",
		"drop.fb": "ignored by fallback\n",
	})

	ig, err := NewIgnore(IgnoreOptions{
		Defaults: true,
		Git:      true,
		Fallback: []string{"*.fb"},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ig.Close() })
	w := New(Options{NoNotify: true, Recursive: true, Ignore: ig})
	w.Add(repo, outside)
	if _, err := w.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	for i := range 8 {
		sub := filepath.Join(repo, fmt.Sprintf("pkg%d", i))
		if _, ok := w.files[filepath.Join(sub, "main.go")]; !ok {
			t.Errorf("missing %s/main.go", sub)
		}
		if _, ok := w.files[filepath.Join(sub, "keep.log")]; !ok {
			t.Errorf("missing negated %s/keep.log", sub)
		}
		if _, ok := w.files[filepath.Join(sub, "drop.log")]; ok {
			t.Errorf("unexpected ignored %s/drop.log", sub)
		}
		if _, ok := w.files[filepath.Join(sub, "gen")]; ok {
			t.Errorf("unexpected ignored dir %s/gen", sub)
		}
	}
	if _, ok := w.files[filepath.Join(nested, "ok.go")]; !ok {
		t.Errorf("missing nested/ok.go")
	}
	if _, ok := w.files[filepath.Join(nested, "bad.tmp")]; ok {
		t.Errorf("unexpected ignored nested/bad.tmp")
	}
	if _, ok := w.files[filepath.Join(outside, "ok.go")]; !ok {
		t.Errorf("missing outside/ok.go")
	}
	if _, ok := w.files[filepath.Join(outside, "drop.fb")]; ok {
		t.Errorf("unexpected fallback-ignored outside/drop.fb")
	}
}

func TestDeepTreeReconcileFrontier(t *testing.T) {
	dir := t.TempDir()
	cur := dir
	for i := range 32 {
		cur = filepath.Join(cur, fmt.Sprintf("d%02d", i))
	}
	if err := os.MkdirAll(cur, 0o755); err != nil {
		t.Fatal(err)
	}
	leaf := filepath.Join(cur, "leaf.txt")
	if err := os.WriteFile(leaf, []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Ignored branch mid-tree, plus an explicit nested root inside an ignored name.
	ignDir := filepath.Join(dir, "d00", "node_modules")
	if err := os.MkdirAll(ignDir, 0o755); err != nil {
		t.Fatal(err)
	}
	ignFile := filepath.Join(ignDir, "skip.js")
	if err := os.WriteFile(ignFile, []byte("skip"), 0o644); err != nil {
		t.Fatal(err)
	}

	w := New(Options{NoNotify: true, Recursive: true, Ignore: DefaultIgnore()})
	w.Add(dir)

	w.mu.Lock()
	_, hasLeaf := w.files[leaf]
	_, hasIgn := w.files[ignFile]
	w.mu.Unlock()
	if !hasLeaf {
		t.Fatalf("deep leaf %s not discovered by frontier reconcile", leaf)
	}
	if hasIgn {
		t.Fatalf("ignored file %s should not be watched", ignFile)
	}

	// Explicitly adding the ignored directory as a nested root watches its entries.
	w.Add(ignDir)
	w.mu.Lock()
	_, hasIgnAfter := w.files[ignFile]
	w.mu.Unlock()
	if !hasIgnAfter {
		t.Fatalf("explicitly added nested root %s did not watch %s", ignDir, ignFile)
	}
}
