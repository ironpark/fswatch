package fswatch

import (
	"fmt"
	"os/exec"
	"path/filepath"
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

func checkIgnore(t *testing.T, ig *Ignore, root string, cases []ignoreCase) {
	t.Helper()
	paths := make([]string, len(cases))
	for i, c := range cases {
		paths[i] = filepath.Join(root, filepath.FromSlash(c.path))
	}
	got := ig.IgnoredAll(paths)
	for i, c := range cases {
		if got[i] != c.want {
			t.Errorf("%s: ignored = %v, want %v", c.path, got[i], c.want)
		}
		// One at a time, from the cache, the same.
		if one := ig.Ignore(paths[i], false); one != c.want {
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
	if DefaultIgnore().Ignored("main.go") {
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
}

func TestIgnoreGit(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("no git")
	}
	root := t.TempDir()
	if out, err := exec.Command("git", "-C", root, "init", "-q").CombinedOutput(); err != nil {
		t.Fatalf("git init: %v\n%s", err, out)
	}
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
	if !ig.Ignored("trace.log") {
		t.Error("relative path trace.log in subdir was not git-ignored")
	}
	if ig.Ignored("a.go") {
		t.Error("relative path a.go was wrongly ignored")
	}
	if !ig.Ignored(filepath.Join("local", "x.go")) {
		t.Error("relative path local/x.go was not ignored by nested .gitignore")
	}

	// A changed .gitignore counts once the answers are reset.
	mkfiles(t, root, map[string]string{".gitignore": "*.log\n"})
	if !ig.Ignored(filepath.Join(root, "generated", "g.go")) {
		t.Error("the cached answer was not kept until Reset")
	}
	ig.Reset()
	checkIgnore(t, ig, root, []ignoreCase{
		{"generated/g.go", false},
		{"keep.log", true},
	})

	// Ignore asks about a directory's other entries at once.
	ig.Reset()
	mkfiles(t, root, map[string]string{"b/x.log": "", "b/y.go": "", "b/z.log": ""})
	ig.Ignore(filepath.Join(root, "b", "x.log"), false)
	ig.mu.Lock()
	z, ok := ig.cache[filepath.Join(root, "b", "z.log")]
	ig.mu.Unlock()
	if !ok || !z {
		t.Errorf("a sibling was not answered with the first: %v, %v", z, ok)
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
	if !ig.Ignored(filepath.Join(root, "node_modules", "x.js")) {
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
	if ig.Ignore("/x/.git/HEAD", true) || ig.Ignored("/x/.git/HEAD") {
		t.Error("nil Ignore ignored a path")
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
