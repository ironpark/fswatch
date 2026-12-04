package fswatch

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
)

type ignoreCase struct {
	path string
	want bool
}

func mustNewIgnore(t *testing.T, opts IgnoreOptions) *Ignore {
	t.Helper()
	ig, err := NewIgnore(opts)
	if err != nil {
		t.Fatalf("NewIgnore: %v", err)
	}
	return ig
}

func initGitRepo(t *testing.T, dir string) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("no git")
	}
	if out, err := exec.Command("git", "-C", dir, "init", "-q").CombinedOutput(); err != nil {
		t.Fatalf("git init: %v\n%s", err, out)
	}
}

func checkIgnore(t *testing.T, ig *Ignore, root string, cases []ignoreCase) {
	t.Helper()
	paths := make([]IgnorePath, len(cases))
	for i, c := range cases {
		p := filepath.Join(root, filepath.FromSlash(c.path))
		paths[i] = IgnorePath{Path: p, IsDir: isDir(p)}
	}
	got := ig.IgnoreAll(paths)
	for i, c := range cases {
		if got[i] != c.want {
			t.Errorf("%s: ignored = %v, want %v", c.path, got[i], c.want)
		}
		// One at a time, from the cache, the same.
		if one := ig.Ignore(paths[i].Path, paths[i].IsDir); one != c.want {
			t.Errorf("%s alone: ignored = %v, want %v", c.path, one, c.want)
		}
	}
}

func TestIgnorePatterns(t *testing.T) {
	root := t.TempDir()
	ig := mustNewIgnore(t, IgnoreOptions{Defaults: true, Patterns: []string{"*.bak"}, Dirs: []string{filepath.Join(root, "out")}})
	checkIgnore(t, ig, root, []ignoreCase{
		{"main.go", false},
		{"a/b.txt", false},
		{"a/b.bak", true},
		{".git/HEAD", true},
		{"a/.hg/store", true},
		{"node_modules/x/index.js", true},
		{"web/node_modules", true},
		{".DS_Store", true},
		{"main.go~", true},
		{".#main.go", true},
		{"#main.go#", true},
		{".main.go.swp", true},
		{"a/4913", true},
		{"a/49130", false},
		{"main.go___jb_tmp___", true},
		{"out/app", true},
		{"out", true},
		{"output/app", false},
	})

	// DefaultPatterns returns a fresh slice that cannot mutate DefaultIgnore.
	pats := DefaultPatterns()
	pats[0] = "main.go"
	if DefaultIgnore().Ignore("main.go", false) {
		t.Error("mutating DefaultPatterns affected DefaultIgnore")
	}
}

func TestIgnoreInvalidPattern(t *testing.T) {
	if _, err := NewIgnore(IgnoreOptions{Patterns: []string{"[unclosed"}}); err == nil {
		t.Fatal("expected error for invalid Pattern")
	}
	if _, err := NewIgnore(IgnoreOptions{Fallback: []string{"[unclosed"}}); err == nil {
		t.Fatal("expected error for invalid Fallback pattern")
	}
	if _, err := NewIgnore(IgnoreOptions{Patterns: []string{"build/out"}}); err == nil {
		t.Fatal("expected error for slash in Pattern")
	}
	if _, err := NewIgnore(IgnoreOptions{Fallback: []string{"/dist"}}); err == nil {
		t.Fatal("expected error for slash in Fallback")
	}
}

func TestIgnoreGit(t *testing.T) {
	root := t.TempDir()
	initGitRepo(t, root)
	mkfiles(t, root, map[string]string{
		".gitignore":     "*.log\n!keep.log\ngenerated/\n",
		"a/.gitignore":   "local/\n",
		"main.go":        "package main\n",
		"a/a.go":         "package a\n",
		"a/local/x.go":   "package local\n",
		"generated/g.go": "package generated\n",
	})
	ig := mustNewIgnore(t, IgnoreOptions{Patterns: []string{".git"}, Dirs: []string{filepath.Join(root, "build")}, Git: true, Fallback: []string{"node_modules"}})
	checkIgnore(t, ig, root, []ignoreCase{
		{"main.go", false},
		{"a/a.go", false},
		{"debug.log", true},
		{"keep.log", false},    // negated
		{"a/trace.log", true},  // a pattern without a slash, at any depth
		{"a/local", true},      // a nested .gitignore
		{"a/local/x.go", true}, // below an ignored directory
		{"local/x.go", false},  // the nested rule is for a/ only
		{"generated/g.go", true},
		{"generated/new/not-yet.go", true}, // a path that does not exist yet
		{".git/index", true},
		{"build/app", true}, // the output directory, not in .gitignore
		{"build", true},
		{"node_modules/x.js", false}, // git's rules replace the fallback
	})

	// Relative paths resolve against CWD and find the enclosing git work tree.
	t.Chdir(filepath.Join(root, "a"))
	if !ig.Ignore("trace.log", false) {
		t.Error("relative path trace.log in subdir was not git-ignored")
	}
	if ig.Ignore("a.go", false) {
		t.Error("relative path a.go was wrongly ignored")
	}
	if !ig.Ignore(filepath.Join("local", "x.go"), false) {
		t.Error("relative path local/x.go was not ignored by nested .gitignore")
	}

	// A changed .gitignore counts once the answers are reset.
	mkfiles(t, root, map[string]string{".gitignore": "*.log\n"})
	if !ig.Ignore(filepath.Join(root, "generated", "g.go"), false) {
		t.Error("the cached answer was not kept until Reset")
	}
	ig.Reset()
	checkIgnore(t, ig, root, []ignoreCase{
		{"generated/g.go", false},
		{"keep.log", true},
	})

	// Ignore asks about a directory's other entries at once, preserving isDir.
	ig.Reset()
	mkfiles(t, root, map[string]string{
		".gitignore":    "*.log\ngenerated/\n",
		"b/x.log":       "",
		"b/y.go":        "",
		"b/z.log":       "",
		"b/generated/g": "",
	})
	ig.Ignore(filepath.Join(root, "b", "x.log"), false)
	ig.mu.Lock()
	z, ok := ig.cache[cacheKey{path: absClean(filepath.Join(root, "b", "z.log")), isDir: false}]
	g, gOK := ig.cache[cacheKey{path: absClean(filepath.Join(root, "b", "generated")), isDir: true}]
	ig.mu.Unlock()
	if !ok || !z {
		t.Errorf("a file sibling was not answered with the first: %v, %v", z, ok)
	}
	if !gOK || !g {
		t.Errorf("a dir sibling was not cached with isDir=true: %v, %v", g, gOK)
	}
}

func TestIgnoreIsDirGitRule(t *testing.T) {
	root := t.TempDir()
	initGitRepo(t, root)
	mkfiles(t, root, map[string]string{
		".gitignore": "generated/\nremoved/\n",
		"main.go":    "package main\n",
	})
	ig := mustNewIgnore(t, IgnoreOptions{Patterns: []string{".git"}, Git: true})

	// Nonexistent directory: isDir=false must NOT match "generated/",
	// while isDir=true MUST match "generated/" and not collide in cache.
	gen := filepath.Join(root, "generated")
	if ig.Ignore(gen, false) {
		t.Fatal("nonexistent generated with isDir=false was wrongly ignored")
	}
	if !ig.Ignore(gen, true) {
		t.Fatal("nonexistent generated with isDir=true was not ignored by generated/")
	}
	// Cached answers stay distinct for isDir=false vs isDir=true.
	if ig.Ignore(gen, false) {
		t.Fatal("cached generated with isDir=false was clobbered by isDir=true")
	}
	if !ig.Ignore(gen, true) {
		t.Fatal("cached generated with isDir=true was clobbered by isDir=false")
	}

	// Deleted directory: create then remove, then check with isDir=true.
	rem := filepath.Join(root, "removed")
	if err := os.Mkdir(rem, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(rem); err != nil {
		t.Fatal(err)
	}
	if !ig.Ignore(rem, true) {
		t.Fatal("deleted directory removed with isDir=true was not ignored by removed/")
	}
	if ig.Ignore(rem, false) {
		t.Fatal("deleted directory removed with isDir=false was wrongly ignored")
	}
}

func TestIgnoreResetGenerationRaceGuard(t *testing.T) {
	t.Run("askGit", func(t *testing.T) {
		root := t.TempDir()
		initGitRepo(t, root)
		mkfiles(t, root, map[string]string{
			".gitignore": "*.log\n",
			"a.log":      "",
		})
		ig := mustNewIgnore(t, IgnoreOptions{Patterns: []string{".git"}, Git: true})
		// Populate top first so beforeCache fires inside askGitBatch.
		if top := ig.top(root); top == "" {
			t.Fatal("expected git work tree")
		}
		var once sync.Once
		ig.beforeCache = func() {
			once.Do(func() { ig.Reset() })
		}
		if !ig.Ignore(filepath.Join(root, "a.log"), false) {
			t.Fatal("in-flight Ignore did not return git's answer")
		}
		ig.mu.Lock()
		n := len(ig.cache)
		ig.mu.Unlock()
		if n != 0 {
			t.Fatalf("cache has %d entries after concurrent Reset, want 0", n)
		}
	})

	t.Run("top", func(t *testing.T) {
		root := t.TempDir()
		initGitRepo(t, root)
		ig := mustNewIgnore(t, IgnoreOptions{Patterns: []string{".git"}, Git: true})
		var once sync.Once
		ig.beforeCache = func() {
			once.Do(func() { ig.Reset() })
		}
		if top := ig.top(root); top == "" {
			t.Fatal("top returned empty for git repo")
		}
		ig.mu.Lock()
		n := len(ig.tops)
		ig.mu.Unlock()
		if n != 0 {
			t.Fatalf("tops has %d entries after concurrent Reset, want 0", n)
		}
	})

	t.Run("concurrent", func(t *testing.T) {
		root := t.TempDir()
		initGitRepo(t, root)
		mkfiles(t, root, map[string]string{
			".gitignore": "*.log\ngenerated/\n",
			"a.log":      "",
			"main.go":    "",
		})
		ig := mustNewIgnore(t, IgnoreOptions{Patterns: []string{".git"}, Git: true})
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 15 {
					_ = ig.Ignore(filepath.Join(root, "a.log"), false)
					_ = ig.ignoreBelow(root, filepath.Join(root, "generated"), true)
					_ = ig.ignoredEntries(root, root, []string{"a.log", "main.go", "generated"}, []bool{false, false, true})
					_ = ig.IgnoreAll([]IgnorePath{{Path: filepath.Join(root, "a.log")}, {Path: filepath.Join(root, "main.go")}})
				}
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 15 {
				ig.Reset()
			}
		}()
		wg.Wait()
	})
}

func TestIgnoreByNameCollisionAndBatchResilience(t *testing.T) {
	t.Run("mixedRelativeAbsolute", func(t *testing.T) {
		root := t.TempDir()
		initGitRepo(t, root)
		mkfiles(t, root, map[string]string{
			".gitignore": "*.log\n",
			"debug.log":  "",
			"main.go":    "",
		})
		ig := mustNewIgnore(t, IgnoreOptions{Patterns: []string{".git"}, Git: true})
		t.Chdir(root)

		absLog := filepath.Join(root, "debug.log")
		absMain := filepath.Join(root, "main.go")
		got := ig.IgnoreAll([]IgnorePath{
			{Path: "debug.log"},
			{Path: absLog},
			{Path: "main.go"},
			{Path: absMain},
		})
		want := []bool{true, true, false, false}
		if !slices.Equal(got, want) {
			t.Fatalf("IgnoredAll mixed rel/abs = %v, want %v", got, want)
		}

		// Direct checkIgnore with unnormalized mixed keys must answer both without clobbering.
		res := ig.checkIgnore(absClean(root), []cacheKey{
			{path: "debug.log", isDir: false},
			{path: absLog, isDir: false},
			{path: "main.go", isDir: false},
			{path: absMain, isDir: false},
		})
		if !res[cacheKey{path: "debug.log"}] || !res[cacheKey{path: absLog}] {
			t.Fatalf("checkIgnore clobbered mixed keys for debug.log: %v", res)
		}
		if v, ok := res[cacheKey{path: "main.go"}]; !ok || v {
			t.Fatalf("checkIgnore main.go rel = (%v, %v), want (false, true)", v, ok)
		}
		if v, ok := res[cacheKey{path: absMain}]; !ok || v {
			t.Fatalf("checkIgnore main.go abs = (%v, %v), want (false, true)", v, ok)
		}
	})

	t.Run("colonPrefixedFiles", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("colon is not valid in Windows file names")
		}
		root := t.TempDir()
		initGitRepo(t, root)
		mkfiles(t, root, map[string]string{
			".gitignore": "*.log\n:!ignored\n:(bar)\n:weird\n",
			"debug.log":  "",
			"main.go":    "",
			":!ignored":  "",
			":!keep":     "",
			":(bar)":     "",
			":(baz)":     "",
			":weird":     "",
		})
		var logs []string
		ig := mustNewIgnore(t, IgnoreOptions{
			Patterns: []string{".git"},
			Git:      true,
			Fallback: []string{"*.fallback"},
			Logf: func(format string, args ...any) {
				logs = append(logs, fmt.Sprintf(format, args...))
			},
		})
		// Single Ignore reads all siblings including :!x and :(bar) files.
		if !ig.Ignore(filepath.Join(root, "debug.log"), false) {
			t.Fatal("debug.log was not ignored when colon-prefixed siblings exist")
		}
		if len(logs) > 0 {
			t.Fatalf("unexpected git errors with colon-prefixed files: %v", logs)
		}
		ig.Reset()
		checkIgnore(t, ig, root, []ignoreCase{
			{"debug.log", true},
			{"main.go", false},
			{":!ignored", true},
			{":!keep", false},
			{":(bar)", true},
			{":(baz)", false},
			{":weird", true},
		})
		if len(logs) > 0 {
			t.Fatalf("unexpected git errors on colon-prefixed IgnoredAll: %v", logs)
		}
	})

	t.Run("symlinkCrossingAndBatchBisect", func(t *testing.T) {
		outer := t.TempDir()
		repo := filepath.Join(outer, "repo")
		outside := filepath.Join(outer, "outside")
		if err := os.MkdirAll(repo, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(outside, "sub", "node_modules"), 0o755); err != nil {
			t.Fatal(err)
		}
		initGitRepo(t, repo)
		mkfiles(t, repo, map[string]string{
			".gitignore": "*.log\n",
			"debug.log":  "",
			"main.go":    "",
		})
		mkfiles(t, outside, map[string]string{
			"a.log":                 "",
			"sub/node_modules/x.js": "",
		})
		extlink := filepath.Join(repo, "extlink")
		if err := os.Symlink(outside, extlink); err != nil {
			t.Skipf("symlink unavailable: %v", err)
		}

		ig := mustNewIgnore(t, IgnoreOptions{
			Patterns: []string{".git"},
			Git:      true,
			Fallback: []string{"node_modules"},
		})

		// Path through symlink stops in top() and uses fallback without poisoning git.
		if ig.Ignore(filepath.Join(extlink, "a.log"), false) {
			t.Error("path beyond symlink to outside dir should use fallback (not repo *.log)")
		}
		if !ig.Ignore(filepath.Join(extlink, "sub", "node_modules", "x.js"), false) {
			t.Error("path beyond symlink did not match Fallback rule")
		}

		// Batch containing a bad pathspec (extlink with isDir=true -> "extlink/" causes
		// git exit 128 "beyond a symbolic link") must NOT poison valid siblings!
		ig.Reset()
		got := ig.ignoredEntries(repo, repo,
			[]string{"debug.log", "extlink", "main.go"},
			[]bool{false, true, false},
		)
		want := []bool{true, false, false}
		if !slices.Equal(got, want) {
			t.Fatalf("ignoredEntries with symlink dir spec = %v, want %v", got, want)
		}
		// Valid siblings were cached despite the bad entry in the same batch.
		ig.mu.Lock()
		dbg, dbgOK := ig.cache[cacheKey{path: absClean(filepath.Join(repo, "debug.log")), isDir: false}]
		mainVal, mainOK := ig.cache[cacheKey{path: absClean(filepath.Join(repo, "main.go")), isDir: false}]
		_, linkOK := ig.cache[cacheKey{path: absClean(extlink), isDir: true}]
		ig.mu.Unlock()
		if !dbgOK || !dbg {
			t.Errorf("debug.log cache = (%v, %v), want (true, true)", dbg, dbgOK)
		}
		if !mainOK || mainVal {
			t.Errorf("main.go cache = (%v, %v), want (false, true)", mainVal, mainOK)
		}
		if linkOK {
			t.Error("failed symlink pathspec should not be cached")
		}
	})

	t.Run("corruptRepoFailsCleanly", func(t *testing.T) {
		if _, err := exec.LookPath("git"); err != nil {
			t.Skip("no git")
		}
		root := t.TempDir()
		mkfiles(t, root, map[string]string{
			".git/HEAD":         "",
			"node_modules/x.js": "",
			"a.go":              "",
			"b.go":              "",
		})
		var logs []string
		ig := mustNewIgnore(t, IgnoreOptions{
			Git:      true,
			Fallback: []string{"node_modules"},
			Logf: func(format string, args ...any) {
				logs = append(logs, fmt.Sprintf(format, args...))
			},
		})
		got := ig.IgnoreAll([]IgnorePath{
			{Path: filepath.Join(root, "a.go")},
			{Path: filepath.Join(root, "b.go")},
			{Path: filepath.Join(root, "node_modules", "x.js")},
		})
		want := []bool{false, false, true}
		if !slices.Equal(got, want) {
			t.Fatalf("IgnoredAll in corrupt repo = %v, want %v", got, want)
		}
		if len(logs) != 1 || !strings.Contains(logs[0], "fallback") {
			t.Fatalf("logs = %q, want 1 fallback message", logs)
		}
	})
}

func TestIgnoreRelAbsNormalization(t *testing.T) {
	t.Run("dirsAndChdir", func(t *testing.T) {
		dirA := t.TempDir()
		dirB := t.TempDir()

		// Relative Dirs resolved against CWD at NewIgnore time, surviving Chdir.
		t.Chdir(dirA)
		igRel := mustNewIgnore(t, IgnoreOptions{Dirs: []string{"build"}})
		if !igRel.Ignore("build/app", false) {
			t.Error("relative path build/app in dirA was not ignored")
		}
		if !igRel.Ignore(filepath.Join(dirA, "build", "app"), false) {
			t.Error("abs path dirA/build/app was not ignored")
		}

		t.Chdir(dirB)
		if igRel.Ignore("build/app", false) {
			t.Error("relative path build/app in dirB wrongly matched dirA's build")
		}
		if !igRel.Ignore(filepath.Join(dirA, "build", "app"), false) {
			t.Error("abs path dirA/build/app stopped matching after Chdir to dirB")
		}

		// Absolute Dirs matched by relative paths (Add(".") + Dirs: ["/abs/build"]).
		igAbs := mustNewIgnore(t, IgnoreOptions{Dirs: []string{filepath.Join(dirA, "build")}})
		t.Chdir(dirA)
		if !igAbs.Ignore("build/app", false) {
			t.Error("relative path build/app did not match absolute Dirs")
		}
		if igAbs.Ignore("src/main.go", false) {
			t.Error("src/main.go wrongly matched build Dirs")
		}
	})

	t.Run("gitCacheAndTopsAcrossChdir", func(t *testing.T) {
		repoA := t.TempDir()
		repoB := t.TempDir()
		nonRepo := t.TempDir()
		initGitRepo(t, repoA)
		initGitRepo(t, repoB)
		mkfiles(t, repoA, map[string]string{".gitignore": "*.log\n", "a.log": ""})
		mkfiles(t, repoB, map[string]string{".gitignore": "", "a.log": ""})
		mkfiles(t, nonRepo, map[string]string{"a.log": "", "node_modules/x.js": ""})

		ig := mustNewIgnore(t, IgnoreOptions{
			Patterns: []string{".git"},
			Git:      true,
			Fallback: []string{"node_modules"},
		})

		t.Chdir(repoA)
		if !ig.Ignore("a.log", false) {
			t.Fatal("a.log in repoA was not ignored")
		}

		t.Chdir(repoB)
		if ig.Ignore("a.log", false) {
			t.Fatal("a.log in repoB hit stale relative cache/top from repoA")
		}

		t.Chdir(nonRepo)
		if ig.Ignore("a.log", false) {
			t.Fatal("a.log outside git repo hit stale relative cache/top")
		}
		if !ig.Ignore("node_modules/x.js", false) {
			t.Fatal("fallback did not apply outside git repo after Chdir")
		}

		// All cache and tops keys must be absolute.
		ig.mu.Lock()
		for k := range ig.cache {
			if !filepath.IsAbs(k.path) {
				t.Errorf("non-absolute cache key: %q", k.path)
			}
		}
		for d := range ig.tops {
			if !filepath.IsAbs(d) {
				t.Errorf("non-absolute tops key: %q", d)
			}
		}
		ig.mu.Unlock()
	})
}

func TestIgnoreFastPathNoGit(t *testing.T) {
	ig := DefaultIgnore()
	// Verify non-git fast path works accurately and does not touch cache/tops.
	if ig.Ignore("/a/b/main.go", false) {
		t.Fatal("/a/b/main.go wrongly ignored")
	}
	if !ig.Ignore("/a/b/main.go~", false) {
		t.Fatal("/a/b/main.go~ not ignored")
	}
	if !ig.Ignore("/a/node_modules/pkg", false) {
		t.Fatal("node_modules not ignored")
	}
	if ig.Ignore("", false) || ig.Ignore("", true) {
		t.Fatal("empty path should not be ignored")
	}
	ig.mu.Lock()
	cLen, tLen := len(ig.cache), len(ig.tops)
	ig.mu.Unlock()
	if cLen != 0 || tLen != 0 {
		t.Fatalf("non-git mode populated cache (%d) or tops (%d)", cLen, tLen)
	}
	if testing.CoverMode() == "" {
		root := filepath.FromSlash("/a")
		p := filepath.FromSlash("/a/b/main.go")
		allocs := testing.AllocsPerRun(100, func() {
			_ = ig.Ignore(p, false)
			_ = ig.Ignore(p, true)
			_ = ig.ignoreBelow(root, p, false)
		})
		if allocs > 0 {
			t.Errorf("non-git fast path allocated %.1f times per run, want 0", allocs)
		}
	}
}

func TestIgnoreBelow(t *testing.T) {
	t.Run("ancestorPatternsAndDirs", func(t *testing.T) {
		base := t.TempDir()
		root := filepath.Join(base, "node_modules", "mypkg")
		ig := mustNewIgnore(t, IgnoreOptions{
			Defaults: true,
			Dirs: []string{
				filepath.Dir(root),           // ancestor containing root -> skipped
				root,                         // root itself -> skipped
				filepath.Join(root, "build"), // strictly below root -> applied
			},
		})

		// Standalone Ignore checks full path (unchanged).
		if !ig.Ignore(filepath.Join(root, "main.go"), false) {
			t.Error("standalone Ignore should still match ancestor node_modules")
		}

		// ignoreBelow checks Patterns only strictly below root and skips Dirs containing root.
		if ig.ignoreBelow(root, filepath.Join(root, "main.go"), false) {
			t.Error("ignoreBelow wrongly matched ancestor node_modules or enclosing Dirs")
		}
		if ig.ignoreBelow(root, filepath.Join(root, "src", "app.go"), false) {
			t.Error("ignoreBelow wrongly matched src/app.go")
		}
		if !ig.ignoreBelow(root, filepath.Join(root, "node_modules", "x.js"), false) {
			t.Error("ignoreBelow did not match node_modules below root")
		}
		if !ig.ignoreBelow(root, filepath.Join(root, "main.go~"), false) {
			t.Error("ignoreBelow did not match editor temp file below root")
		}
		if !ig.ignoreBelow(root, filepath.Join(root, "build", "app"), false) {
			t.Error("ignoreBelow did not match Dirs strictly below root")
		}
		if !ig.ignoreBelow(root, filepath.Join(root, "build"), true) {
			t.Error("ignoreBelow did not match build dir strictly below root")
		}

		// Mixed relative root / path.
		if err := os.MkdirAll(filepath.Join(root, "build"), 0o755); err != nil {
			t.Fatal(err)
		}
		t.Chdir(root)
		if ig.ignoreBelow(".", "main.go", false) {
			t.Error("ignoreBelow(\".\", \"main.go\") wrongly ignored")
		}
		if !ig.ignoreBelow(".", "build/app", false) {
			t.Error("ignoreBelow(\".\", \"build/app\") did not match abs Dirs below root")
		}
	})

	t.Run("gitAndFallbackBelowAncestor", func(t *testing.T) {
		base := t.TempDir()
		// Outside git repo, under node_modules/mypkg.
		noGitRoot := filepath.Join(base, "node_modules", "nogit")
		if err := os.MkdirAll(noGitRoot, 0o755); err != nil {
			t.Fatal(err)
		}
		ig := mustNewIgnore(t, IgnoreOptions{
			Patterns: []string{".git"},
			Git:      true,
			Fallback: []string{"node_modules"},
		})
		if ig.ignoreBelow(noGitRoot, filepath.Join(noGitRoot, "main.go"), false) {
			t.Error("ignoreBelow matched ancestor node_modules via Fallback")
		}
		if !ig.ignoreBelow(noGitRoot, filepath.Join(noGitRoot, "node_modules", "x.js"), false) {
			t.Error("ignoreBelow did not match node_modules below root via Fallback")
		}

		// Inside git repo, under node_modules/repo.
		repo := filepath.Join(base, "node_modules", "repo")
		if err := os.MkdirAll(repo, 0o755); err != nil {
			t.Fatal(err)
		}
		initGitRepo(t, repo)
		mkfiles(t, repo, map[string]string{
			".gitignore": "*.log\ngenerated/\n",
			"main.go":    "",
			"a.log":      "",
		})
		igGit := mustNewIgnore(t, IgnoreOptions{
			Defaults: true,
			Git:      true,
		})
		if igGit.ignoreBelow(repo, filepath.Join(repo, "main.go"), false) {
			t.Error("ignoreBelow in git repo wrongly matched ancestor node_modules")
		}
		if !igGit.ignoreBelow(repo, filepath.Join(repo, "a.log"), false) {
			t.Error("ignoreBelow in git repo did not match *.log")
		}
		if !igGit.ignoreBelow(repo, filepath.Join(repo, "generated"), true) {
			t.Error("ignoreBelow in git repo did not match generated/ with isDir=true")
		}
		if igGit.ignoreBelow(repo, filepath.Join(repo, "generated"), false) {
			t.Error("ignoreBelow in git repo wrongly matched nonexistent generated with isDir=false")
		}
	})
}

func TestIgnoreEntries(t *testing.T) {
	t.Run("nonGitBelowAncestor", func(t *testing.T) {
		base := t.TempDir()
		root := filepath.Join(base, "node_modules", "mypkg")
		ig := mustNewIgnore(t, IgnoreOptions{
			Defaults: true,
			Dirs: []string{
				filepath.Dir(root),
				root,
				filepath.Join(root, "build"),
			},
		})

		got := ig.ignoredEntries(root, root,
			[]string{"main.go", "node_modules", "main.go~", "build", ""},
			[]bool{false, true, false, true, false},
		)
		want := []bool{false, true, true, true, false}
		if !slices.Equal(got, want) {
			t.Fatalf("ignoredEntries at root = %v, want %v", got, want)
		}

		// Entries inside an ignored pattern subdir below root are all ignored.
		gotNM := ig.ignoredEntries(root, filepath.Join(root, "node_modules"),
			[]string{"a.js", "b.js"}, []bool{false, false})
		if !slices.Equal(gotNM, []bool{true, true}) {
			t.Fatalf("ignoredEntries in node_modules = %v, want [true true]", gotNM)
		}

		// Entries inside an ignored Dir below root are all ignored.
		gotBuild := ig.ignoredEntries(root, filepath.Join(root, "build"),
			[]string{"app"}, []bool{false})
		if !slices.Equal(gotBuild, []bool{true}) {
			t.Fatalf("ignoredEntries in build = %v, want [true]", gotBuild)
		}

		// Dotfile pattern ".*" must not treat dir "." (with root == "") as ignored.
		igDot := mustNewIgnore(t, IgnoreOptions{Patterns: []string{".*"}})
		gotDot := igDot.ignoredEntries("", ".", []string{"main.go", ".env"}, []bool{false, false})
		if !slices.Equal(gotDot, []bool{false, true}) {
			t.Fatalf("ignoredEntries(\"\", \".\", ...) with .* = %v, want [false true]", gotDot)
		}
	})

	t.Run("gitBatchNoReadDir", func(t *testing.T) {
		base := t.TempDir()
		repo := filepath.Join(base, "node_modules", "repo")
		if err := os.MkdirAll(repo, 0o755); err != nil {
			t.Fatal(err)
		}
		initGitRepo(t, repo)
		mkfiles(t, repo, map[string]string{
			".gitignore": "*.log\ngenerated/\n",
			"main.go":    "",
			"b/x.log":    "",
			"b/y.go":     "",
			"b/z.log":    "",
		})
		ig := mustNewIgnore(t, IgnoreOptions{
			Defaults: true,
			Git:      true,
		})

		// Batch-evaluate entries at repo root including nonexistent dir with isDir=true vs false.
		got := ig.ignoredEntries(repo, repo,
			[]string{"main.go", "a.log", "generated", "generated", "node_modules"},
			[]bool{false, false, false, true, true},
		)
		want := []bool{false, true, false, true, true}
		if !slices.Equal(got, want) {
			t.Fatalf("ignoredEntries in git repo = %v, want %v", got, want)
		}

		// Verify ignoredEntries does NOT read sibling entries from disk via os.ReadDir.
		bDir := filepath.Join(repo, "b")
		gotB := ig.ignoredEntries(repo, bDir, []string{"x.log"}, []bool{false})
		if !slices.Equal(gotB, []bool{true}) {
			t.Fatalf("ignoredEntries(b, [x.log]) = %v, want [true]", gotB)
		}
		ig.mu.Lock()
		_, xCached := ig.cache[cacheKey{path: absClean(filepath.Join(bDir, "x.log")), isDir: false}]
		_, zCached := ig.cache[cacheKey{path: absClean(filepath.Join(bDir, "z.log")), isDir: false}]
		ig.mu.Unlock()
		if !xCached {
			t.Error("x.log should be cached after ignoredEntries")
		}
		if zCached {
			t.Error("z.log should NOT be cached: ignoredEntries must not call uncachedSiblings/ReadDir")
		}
	})
}

func TestIsGitIgnoreFile(t *testing.T) {
	cases := []struct {
		path string
		want bool
	}{
		{"", false},
		{".gitignore", true},
		{"a/b/.gitignore", true},
		{"/repo/.gitignore", true},
		{".git/info/exclude", true},
		{"./.git/info/exclude", true},
		{"/repo/.git/info/exclude", true},
		{"/repo/foo.git/info/exclude", false},
		{"/repo/not.gitignore", false},
		{"/repo/main.go", false},
	}
	for _, c := range cases {
		if got := isGitIgnoreFile(filepath.FromSlash(c.path)); got != c.want {
			t.Errorf("isGitIgnoreFile(%q) = %v, want %v", c.path, got, c.want)
		}
	}
}

func TestIgnoreWithoutGit(t *testing.T) {
	root := t.TempDir()
	mkfiles(t, root, map[string]string{".gitignore": "*.go\n", "a.go": "package a\n"})
	ig := mustNewIgnore(t, IgnoreOptions{Patterns: []string{".git"}, Dirs: []string{filepath.Join(root, "out")}, Git: true, Fallback: []string{"node_modules"}})
	ig.git = "" // as when git is not on PATH
	checkIgnore(t, ig, root, []ignoreCase{
		{"a.go", false}, // .gitignore is git's, unread without it
		{"node_modules/pkg/index.js", true},
		{"web/node_modules", true},
		{"out/app.exe", true},
		{"output/app", false},
		{".git/HEAD", true},
	})
}

func TestIgnoreGitFailureLogs(t *testing.T) {
	root := t.TempDir()
	mkfiles(t, root, map[string]string{".git/HEAD": "", "node_modules/x.js": ""})
	var mu sync.Mutex
	var logs []string
	ig := mustNewIgnore(t, IgnoreOptions{
		Git:      true,
		Fallback: []string{"node_modules"},
		Logf: func(format string, args ...any) {
			mu.Lock()
			logs = append(logs, fmt.Sprintf(format, args...))
			mu.Unlock()
		},
	})
	ig.git = filepath.Join(root, "nonexistent-git-binary")
	if !ig.Ignore(filepath.Join(root, "node_modules", "x.js"), false) {
		t.Fatal("fallback rule did not apply after git failure")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(logs) == 0 || !strings.Contains(logs[0], "fallback") {
		t.Fatalf("logs = %q, want fallback message", logs)
	}
}

// Outside a git work tree, git is not asked, and the fallback applies.
func TestIgnoreOutsideWorkTree(t *testing.T) {
	root := t.TempDir()
	ig := mustNewIgnore(t, IgnoreOptions{Git: true, Fallback: []string{"node_modules"}})
	checkIgnore(t, ig, root, []ignoreCase{
		{"a.go", false},
		{"node_modules/x", true},
	})
}

func TestIgnoreNil(t *testing.T) {
	var ig *Ignore
	if ig.Ignore("/x/.git/HEAD", true) || ig.Ignore("/x/.git/HEAD", false) {
		t.Error("nil Ignore ignored a path")
	}
	if got := ig.IgnoreAll([]IgnorePath{{Path: "/x/.git/HEAD", IsDir: false}}); !slices.Equal(got, []bool{false}) {
		t.Errorf("nil Ignore IgnoreAll = %v, want [false]", got)
	}
	if ig.ignoreBelow("/x", "/x/.git/HEAD", true) {
		t.Error("nil Ignore ignoreBelow ignored a path")
	}
	if got := ig.ignoredEntries("/x", "/x", []string{"a.go"}, []bool{false}); !slices.Equal(got, []bool{false}) {
		t.Errorf("nil Ignore ignoredEntries = %v, want [false]", got)
	}
	var fn IgnoreFunc
	if fn.Ignore("/x", false) {
		t.Error("nil IgnoreFunc ignored a path")
	}
	ig.Reset()
}

func TestIgnoreResetClearsTops(t *testing.T) {
	ig := mustNewIgnore(t, IgnoreOptions{Git: true})
	ig.mu.Lock()
	ig.tops["/a/b"] = "/a"
	ig.mu.Unlock()
	ig.Reset()
	ig.mu.Lock()
	n := len(ig.tops)
	ig.mu.Unlock()
	if n != 0 {
		t.Fatalf("tops after Reset has %d entries, want 0", n)
	}
}
