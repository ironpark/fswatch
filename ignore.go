package fswatch

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Ignorer reports whether a path found in a watched directory should be
// left out, with all below it. Implementations must be safe for
// concurrent use.
type Ignorer interface {
	Ignore(path string, isDir bool) bool
}

// IgnoreFunc adapts a function to an [Ignorer].
type IgnoreFunc func(path string, isDir bool) bool

// Ignore calls f(path, isDir), returning false when f is nil.
func (f IgnoreFunc) Ignore(path string, isDir bool) bool {
	return f != nil && f(path, isDir)
}

var defaultPatterns = []string{
	".git", ".hg", ".svn", "node_modules", ".DS_Store",
	"*~", ".#*", "#*#",
	"*.swp", "*.swo", "*.swx", "4913",
	"*___jb_tmp___", "*___jb_old___",
}

// DefaultPatterns returns a copy of the names [DefaultIgnore] leaves out:
// version control directories, node_modules, Finder's .DS_Store, and the
// temporary and backup files editors write beside the file they save:
// Emacs's backups, lock files and auto-saves, Vim's swap files and the
// file 4913 it writes to test a directory, and JetBrains' safe-write
// copies.
func DefaultPatterns() []string {
	return slices.Clone(defaultPatterns)
}

// IgnoreOptions configure an [Ignore].
type IgnoreOptions struct {
	// Defaults includes [DefaultPatterns] in addition to Patterns.
	Defaults bool
	// Patterns are matched, with path.Match, against each element of a
	// path: a match leaves out the path and all below it, wherever the
	// element is.
	Patterns []string
	// Dirs are directories left out with all below them, such as a
	// build's output.
	Dirs []string
	// Git also leaves out what git ignores, by its .gitignore files,
	// .git/info/exclude and core.excludesFile, for a path in a git work
	// tree. Git is asked, with git check-ignore, once for each work tree
	// in a call to IgnoredAll, and once for each directory in a call to
	// Ignore, which asks about the directory's other entries meanwhile.
	// A [Watcher] or [Tree] using an *Ignore resets it automatically when
	// a .gitignore changes; [Ignore.Reset] may also be called directly.
	Git bool
	// Fallback are patterns, as Patterns, that apply where git's rules
	// do not: without Git, outside a work tree, or where git is not
	// installed or fails.
	Fallback []string
	// Logf, when set, is told when git ignore rules cannot be used and
	// Fallback applies instead.
	Logf func(format string, args ...any)
}

// Ignore leaves out paths by their names, by the directories they are
// in, and optionally by what git ignores. It implements [Ignorer]. A
// nil *Ignore leaves out nothing. It is safe for concurrent use.
type Ignore struct {
	o   IgnoreOptions
	git string // the git program, or "" when not asked or not found
	gen atomic.Uint64

	mu      sync.Mutex
	cache   map[string]bool   // git's answers
	tops    map[string]string // a directory's git work tree, or ""
	nextSub uint64
	subs    map[uint64]func()
}

// ignoreCacheMax bounds the answers kept; past it they are forgotten.
const ignoreCacheMax = 50000

// NewIgnore returns the rules opts describes, returning an error if any
// pattern in Patterns or Fallback has invalid [path.Match] syntax.
func NewIgnore(opts IgnoreOptions) (*Ignore, error) {
	for _, pat := range opts.Patterns {
		if _, err := path.Match(pat, ""); err != nil {
			return nil, fmt.Errorf("fswatch: invalid ignore pattern %q: %w", pat, err)
		}
	}
	for _, pat := range opts.Fallback {
		if _, err := path.Match(pat, ""); err != nil {
			return nil, fmt.Errorf("fswatch: invalid fallback ignore pattern %q: %w", pat, err)
		}
	}
	ig := &Ignore{
		cache: map[string]bool{},
		tops:  map[string]string{},
	}
	ig.o.Logf = opts.Logf
	if opts.Defaults {
		ig.o.Defaults = true
		ig.o.Patterns = append(ig.o.Patterns, defaultPatterns...)
	}
	ig.o.Patterns = append(ig.o.Patterns, opts.Patterns...)
	ig.o.Fallback = append([]string(nil), opts.Fallback...)
	for _, d := range opts.Dirs {
		if d != "" {
			ig.o.Dirs = append(ig.o.Dirs, filepath.Clean(d))
		}
	}
	if opts.Git {
		ig.o.Git = true
		var err error
		ig.git, err = exec.LookPath("git")
		if err != nil {
			ig.logf("git not found on PATH; using fallback ignore rules")
		}
	}
	return ig, nil
}

// DefaultIgnore returns rules that leave out [DefaultPatterns].
func DefaultIgnore() *Ignore {
	ig, err := NewIgnore(IgnoreOptions{Defaults: true})
	if err != nil {
		panic(err)
	}
	return ig
}

func (ig *Ignore) logf(format string, args ...any) {
	if ig != nil && ig.o.Logf != nil {
		ig.o.Logf(format, args...)
	}
}

func (ig *Ignore) usesGit() bool {
	return ig != nil && ig.o.Git && ig.git != ""
}

func (ig *Ignore) generation() uint64 {
	if ig == nil {
		return 0
	}
	return ig.gen.Load()
}

// onReset registers fn to be called whenever Reset runs, returning its
// subscription ID and an unregister function.
func (ig *Ignore) onReset(fn func()) (id uint64, cancel func()) {
	if ig == nil {
		return 0, func() {}
	}
	ig.mu.Lock()
	ig.nextSub++
	id = ig.nextSub
	if ig.subs == nil {
		ig.subs = map[uint64]func(){}
	}
	ig.subs[id] = fn
	ig.mu.Unlock()
	return id, func() {
		ig.mu.Lock()
		delete(ig.subs, id)
		ig.mu.Unlock()
	}
}

// Reset forgets git's answers, for when git ignore rules changed outside
// a watched directory (such as core.excludesFile). Any running [Watcher]
// or [Tree] using ig is notified to refresh automatically.
func (ig *Ignore) Reset() {
	ig.resetFrom(0)
}

func (ig *Ignore) resetFrom(skipID uint64) {
	if ig == nil {
		return
	}
	ig.mu.Lock()
	ig.cache = map[string]bool{}
	ig.tops = map[string]string{}
	ig.gen.Add(1)
	var notify []func()
	for id, fn := range ig.subs {
		if id != skipID {
			notify = append(notify, fn)
		}
	}
	ig.mu.Unlock()
	for _, fn := range notify {
		fn()
	}
}

// Ignore reports whether path is left out, implementing [Ignorer].
// isDir is not needed by the rules.
func (ig *Ignore) Ignore(path string, isDir bool) bool {
	return ig.filter([]string{path}, true)[0]
}

// Ignored reports whether path is left out.
func (ig *Ignore) Ignored(path string) bool {
	return ig.filter([]string{path}, true)[0]
}

// IgnoredAll reports, for each of paths, whether it is left out, asking
// git at most once for each work tree.
func (ig *Ignore) IgnoredAll(paths []string) []bool {
	return ig.filter(paths, false)
}

// isGitIgnoreFile reports whether path is a git ignore rules file.
func isGitIgnoreFile(p string) bool {
	if filepath.Base(p) == ".gitignore" {
		return true
	}
	s := filepath.ToSlash(p)
	return s == ".git/info/exclude" || strings.HasSuffix(s, "/.git/info/exclude")
}

// filter is Filter; siblings has git asked about the other entries of
// each directory too, so that the next of them is answered from the
// cache.
func (ig *Ignore) filter(paths []string, siblings bool) []bool {
	out := make([]bool, len(paths))
	if ig == nil {
		return out
	}
	clean := make([]string, len(paths))
	ask, needTop := ig.classify(paths, clean, out)
	ig.resolveTops(needTop, clean, out, ask)
	ig.askGit(ask, clean, out, siblings)
	return out
}

// classify answers what it can without asking git: a path already
// answered by the patterns, the directories, the cache, or a work tree
// named in tops. It fills clean with the paths cleaned and out with
// those answers, and returns, per work tree, the indexes of the paths
// left to ask git about, and the indexes of those whose work tree is
// not known yet. ig.mu is held while the caches are read.
func (ig *Ignore) classify(paths, clean []string, out []bool) (ask map[string][]int, needTop []int) {
	ask = map[string][]int{}
	ig.mu.Lock()
	for i, p := range paths {
		p = filepath.Clean(p)
		clean[i] = p
		if ig.fixed(p) {
			out[i] = true
			continue
		}
		if v, ok := ig.cache[p]; ok {
			out[i] = v
			continue
		}
		if ig.git == "" {
			out[i] = matchAny(ig.o.Fallback, p)
			continue
		}
		if top, ok := ig.tops[filepath.Dir(p)]; ok {
			if top == "" {
				out[i] = matchAny(ig.o.Fallback, p)
			} else {
				ask[top] = append(ask[top], i)
			}
			continue
		}
		needTop = append(needTop, i)
	}
	ig.mu.Unlock()
	return ask, needTop
}

// resolveTops finds the work tree of each path classify could not name
// one for, and queues it for git too; a path in no work tree is
// answered by the fallback patterns.
func (ig *Ignore) resolveTops(needTop []int, clean []string, out []bool, ask map[string][]int) {
	for _, i := range needTop {
		top := ig.top(filepath.Dir(clean[i]))
		if top == "" {
			out[i] = matchAny(ig.o.Fallback, clean[i])
			continue
		}
		ask[top] = append(ask[top], i)
	}
}

// askGit asks git check-ignore once per work tree, caches its answers,
// and records for each queued path whether it is left out; where git
// cannot say, the fallback patterns answer.
func (ig *Ignore) askGit(ask map[string][]int, clean []string, out []bool, siblings bool) {
	for top, idx := range ask {
		names := make([]string, 0, len(idx))
		for _, i := range idx {
			names = append(names, clean[i])
		}
		if siblings {
			names = append(names, ig.uncachedSiblings(names)...)
		}
		ignored, ok := ig.checkIgnore(top, names)
		ig.mu.Lock()
		if len(ig.cache) > ignoreCacheMax {
			ig.cache = map[string]bool{}
		}
		if ok {
			for _, n := range names {
				ig.cache[n] = ignored[n]
			}
		}
		for _, i := range idx {
			if ok {
				out[i] = ignored[clean[i]]
			} else {
				out[i] = matchAny(ig.o.Fallback, clean[i])
			}
		}
		ig.mu.Unlock()
	}
}

// fixed reports whether the patterns or the directories leave out p.
func (ig *Ignore) fixed(p string) bool {
	if matchAny(ig.o.Patterns, p) {
		return true
	}
	for _, d := range ig.o.Dirs {
		if within(d, p) {
			return true
		}
	}
	return false
}

// uncachedSiblings returns the entries of the directories of paths that
// have no answer yet.
func (ig *Ignore) uncachedSiblings(paths []string) []string {
	seen := map[string]bool{}
	for _, p := range paths {
		seen[p] = true
	}
	var out []string
	for _, p := range paths {
		dir := filepath.Dir(p)
		if seen[dir+"/"] {
			continue
		}
		seen[dir+"/"] = true
		des, _ := os.ReadDir(dir)
		ig.mu.Lock()
		for _, de := range des {
			s := filepath.Join(dir, de.Name())
			if _, ok := ig.cache[s]; !ok && !seen[s] && !ig.fixed(s) {
				seen[s] = true
				out = append(out, s)
			}
		}
		ig.mu.Unlock()
	}
	return out
}

// matchAny reports whether a pattern matches an element of p.
func matchAny(patterns []string, p string) bool {
	if len(patterns) == 0 {
		return false
	}
	for el := range strings.SplitSeq(filepath.ToSlash(p), "/") {
		if el == "" {
			continue
		}
		for _, pat := range patterns {
			if ok, _ := path.Match(pat, el); ok {
				return true
			}
		}
	}
	return false
}

// top returns the git work tree dir is in, or "". ig.mu must not be held.
func (ig *Ignore) top(dir string) string {
	start := dir
	if !filepath.IsAbs(start) {
		if abs, err := filepath.Abs(start); err == nil {
			start = abs
		}
	}
	var walked []string
	top := ""
	for d := start; ; d = filepath.Dir(d) {
		ig.mu.Lock()
		t, ok := ig.tops[d]
		ig.mu.Unlock()
		if ok {
			top = t
			break
		}
		walked = append(walked, d)
		// A directory or, in a linked work tree or a submodule, a file.
		if _, err := os.Lstat(filepath.Join(d, ".git")); err == nil {
			top = d
			break
		}
		if d == filepath.Dir(d) {
			break
		}
	}
	if len(walked) > 0 || start != dir {
		ig.mu.Lock()
		if len(ig.tops) > ignoreCacheMax {
			ig.tops = map[string]string{}
		}
		for _, d := range walked {
			ig.tops[d] = top
		}
		if start != dir {
			ig.tops[dir] = top
		}
		ig.mu.Unlock()
	}
	return top
}

// checkIgnore asks git which of paths it ignores, by their names relative
// to top, which survive symbolic links in top's own path. ok is false
// when git could not answer.
func (ig *Ignore) checkIgnore(top string, paths []string) (ignored map[string]bool, ok bool) {
	var in bytes.Buffer
	byName := map[string]string{}
	for _, p := range paths {
		target := p
		if !filepath.IsAbs(target) {
			abs, err := filepath.Abs(target)
			if err != nil {
				return nil, false
			}
			target = abs
		}
		rel, err := filepath.Rel(top, target)
		if err != nil {
			return nil, false
		}
		rel = filepath.ToSlash(rel)
		byName[rel] = p
		in.WriteString(rel)
		in.WriteByte(0)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, ig.git, "-C", top, "check-ignore", "--stdin", "-z")
	cmd.Stdin = &in
	out, err := cmd.Output()
	if err != nil {
		// Status 1 is git's "none of them".
		if ee, isExit := err.(*exec.ExitError); !isExit || ee.ExitCode() != 1 {
			ig.logf("git check-ignore in %s failed: %v; using fallback ignore rules", top, err)
			return nil, false
		}
	}
	ignored = map[string]bool{}
	for name := range bytes.SplitSeq(out, []byte{0}) {
		if p, found := byName[string(name)]; found {
			ignored[p] = true
		}
	}
	return ignored, true
}
