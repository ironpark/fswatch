package fswatch

import (
	"bytes"
	"context"
	"errors"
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

type cacheKey struct {
	path  string
	isDir bool
}

// Ignore leaves out paths by their names, by the directories they are
// in, and optionally by what git ignores. It implements [Ignorer]. A
// nil *Ignore leaves out nothing. It is safe for concurrent use.
type Ignore struct {
	o   IgnoreOptions
	git string // the git program, or "" when not asked or not found
	gen atomic.Uint64

	// beforeCache, when set, is called just before git results or tops are
	// cached; for tests.
	beforeCache func()

	mu      sync.Mutex
	cache   map[cacheKey]bool // git's answers, keyed by normalized path and isDir
	tops    map[string]string // a normalized directory's git work tree, or ""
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
		cache: map[cacheKey]bool{},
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
			ig.o.Dirs = append(ig.o.Dirs, absClean(d))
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
	ig.cache = map[cacheKey]bool{}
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
// When [IgnoreOptions.Git] is enabled, isDir lets git match
// directory-only rules (such as "generated/") even when path does not
// exist on disk.
func (ig *Ignore) Ignore(path string, isDir bool) bool {
	if ig == nil || path == "" {
		return false
	}
	if ig.git == "" {
		return ig.matchNoGit(path)
	}
	return ig.filter("", []string{path}, []bool{isDir}, true)[0]
}

// Ignored reports whether path is left out.
func (ig *Ignore) Ignored(path string) bool {
	if ig == nil || path == "" {
		return false
	}
	if ig.git == "" {
		return ig.matchNoGit(path)
	}
	return ig.filter("", []string{path}, nil, true)[0]
}

// IgnoredAll reports, for each of paths, whether it is left out, asking
// git at most once for each work tree.
func (ig *Ignore) IgnoredAll(paths []string) []bool {
	out := make([]bool, len(paths))
	if ig == nil || len(paths) == 0 {
		return out
	}
	if ig.git == "" {
		for i, p := range paths {
			if p != "" {
				out[i] = ig.matchNoGit(p)
			}
		}
		return out
	}
	return ig.filter("", paths, nil, false)
}

// ignoreBelow reports whether path below watched root is left out.
// Patterns and Fallback match only path segments strictly below root,
// and Dirs entries containing root itself are skipped.
func (ig *Ignore) ignoreBelow(root, path string, isDir bool) bool {
	if ig == nil || path == "" {
		return false
	}
	if root == "" {
		return ig.Ignore(path, isDir)
	}
	if ig.git == "" {
		return ig.matchNoGitBelow(root, path)
	}
	return ig.filter(root, []string{path}, []bool{isDir}, true)[0]
}

// ignoredEntries reports, for each entry name directly under dir (below
// root), whether it is left out, without reading dir again.
func (ig *Ignore) ignoredEntries(root, dir string, names []string, isDirs []bool) []bool {
	out := make([]bool, len(names))
	if ig == nil || len(names) == 0 {
		return out
	}
	var (
		dirRel   string
		dirBelow bool
	)
	if root != "" {
		dirRel, dirBelow = relBelow(root, dir)
		if !dirBelow {
			paths := make([]string, len(names))
			for i, name := range names {
				if name != "" {
					paths[i] = filepath.Join(dir, name)
				}
			}
			return ig.filter(root, paths, isDirs, false)
		}
	} else {
		dirRel = filepath.Clean(dir)
		if dirRel == "." {
			dirRel = ""
		}
	}

	if dirRel != "" && matchAny(ig.o.Patterns, dirRel) {
		for i, name := range names {
			if name != "" {
				out[i] = true
			}
		}
		return out
	}

	var absRoot, absDir string
	hasDirs := len(ig.o.Dirs) > 0
	if hasDirs || ig.git != "" {
		absDir = absClean(dir)
		if root != "" {
			absRoot = absClean(root)
		}
	}
	if hasDirs && ig.inDirsBelow(absRoot, absDir) {
		for i, name := range names {
			if name != "" {
				out[i] = true
			}
		}
		return out
	}

	dirFallback := dirRel != "" && matchAny(ig.o.Fallback, dirRel)
	if ig.git == "" {
		for i, name := range names {
			if name == "" {
				continue
			}
			if matchAny(ig.o.Patterns, name) || dirFallback || matchAny(ig.o.Fallback, name) {
				out[i] = true
				continue
			}
			if hasDirs && ig.inDirsBelow(absRoot, filepath.Join(absDir, name)) {
				out[i] = true
			}
		}
		return out
	}

	keys := make([]cacheKey, len(names))
	var pending []int
	for i, name := range names {
		if name == "" {
			continue
		}
		if matchAny(ig.o.Patterns, name) {
			out[i] = true
			continue
		}
		absP := filepath.Join(absDir, name)
		if hasDirs && ig.inDirsBelow(absRoot, absP) {
			out[i] = true
			continue
		}
		keys[i] = cacheKey{path: absP, isDir: isDirAt(isDirs, i)}
		pending = append(pending, i)
	}
	if len(pending) == 0 {
		return out
	}

	var uncached []int
	ig.mu.Lock()
	dirTop, haveDirTop := ig.tops[absDir]
	for _, i := range pending {
		if v, ok := ig.cache[keys[i]]; ok {
			out[i] = v
		} else {
			uncached = append(uncached, i)
		}
	}
	ig.mu.Unlock()
	if len(uncached) == 0 {
		return out
	}

	fallbackAt := func(i int) bool {
		return dirFallback || matchAny(ig.o.Fallback, names[i])
	}

	ask := map[string][]int{}
	for _, i := range uncached {
		parent := filepath.Dir(keys[i].path)
		var top string
		if parent == absDir {
			if !haveDirTop {
				dirTop = ig.top(absDir)
				haveDirTop = true
			}
			top = dirTop
		} else {
			top = ig.top(parent)
		}
		if top == "" {
			out[i] = fallbackAt(i)
		} else {
			ask[top] = append(ask[top], i)
		}
	}

	ig.askGitBatch(ask, keys, out, fallbackAt, false, root, absRoot)
	return out
}

// isGitIgnoreFile reports whether path is a git ignore rules file.
func isGitIgnoreFile(p string) bool {
	if p == "" {
		return false
	}
	p = filepath.Clean(p)
	if filepath.Base(p) == ".gitignore" {
		return true
	}
	s := filepath.ToSlash(p)
	return s == ".git/info/exclude" || strings.HasSuffix(s, "/.git/info/exclude")
}

func absClean(p string) string {
	if p == "" {
		return ""
	}
	if abs, err := filepath.Abs(p); err == nil {
		return abs
	}
	return filepath.Clean(p)
}

func isDirAt(isDirs []bool, i int) bool {
	return i < len(isDirs) && isDirs[i]
}

// relBelow returns the path of p strictly below root, or ("", false) if
// p is not within root. When p == root, it returns ("", true).
func relBelow(root, p string) (rel string, below bool) {
	cleanRoot := filepath.Clean(root)
	cleanP := filepath.Clean(p)
	if filepath.IsAbs(cleanRoot) != filepath.IsAbs(cleanP) {
		cleanRoot = absClean(cleanRoot)
		cleanP = absClean(cleanP)
	}
	if !within(cleanRoot, cleanP) {
		return "", false
	}
	if cleanP == cleanRoot {
		return "", true
	}
	if cleanRoot == "." {
		return cleanP, true
	}
	if strings.HasSuffix(cleanRoot, string(filepath.Separator)) {
		return cleanP[len(cleanRoot):], true
	}
	return cleanP[len(cleanRoot)+1:], true
}

func matchPath(root, cleanP string) (patPath string, below bool) {
	if root == "" {
		return cleanP, false
	}
	if rel, ok := relBelow(root, cleanP); ok {
		return rel, true
	}
	return cleanP, false
}

func (ig *Ignore) inDirsBelow(absRoot, absPath string) bool {
	for _, d := range ig.o.Dirs {
		if absRoot != "" && within(d, absRoot) {
			continue
		}
		if within(d, absPath) {
			return true
		}
	}
	return false
}

func (ig *Ignore) matchNoGit(p string) bool {
	clean := filepath.Clean(p)
	if matchAny(ig.o.Patterns, clean) || matchAny(ig.o.Fallback, clean) {
		return true
	}
	if len(ig.o.Dirs) == 0 {
		return false
	}
	return ig.inDirsBelow("", absClean(clean))
}

func (ig *Ignore) matchNoGitBelow(root, p string) bool {
	clean := filepath.Clean(p)
	patPath, below := matchPath(root, clean)
	if matchAny(ig.o.Patterns, patPath) || matchAny(ig.o.Fallback, patPath) {
		return true
	}
	if len(ig.o.Dirs) == 0 {
		return false
	}
	absRoot := ""
	if below {
		absRoot = absClean(root)
	}
	return ig.inDirsBelow(absRoot, absClean(clean))
}

// filter evaluates paths with git rules; siblings has git asked about
// the other entries of each directory too, so that the next of them is
// answered from the cache.
func (ig *Ignore) filter(root string, paths []string, isDirs []bool, siblings bool) []bool {
	out := make([]bool, len(paths))
	if ig == nil || len(paths) == 0 {
		return out
	}
	var absRoot string
	if root != "" {
		absRoot = absClean(root)
	}
	keys := make([]cacheKey, len(paths))
	patPaths := make([]string, len(paths))
	ask, needTop := ig.classify(root, absRoot, paths, isDirs, keys, patPaths, out)
	ask = ig.resolveTops(needTop, keys, patPaths, out, ask)
	ig.askGitBatch(ask, keys, out, func(i int) bool {
		return matchAny(ig.o.Fallback, patPaths[i])
	}, siblings, root, absRoot)
	return out
}

// classify answers what it can without asking git: a path already
// answered by the patterns, the directories, the cache, or a work tree
// named in tops. It fills keys with normalized cache keys, patPaths
// with the path used for pattern/fallback matching, and out with those
// answers, returning per work tree the indexes left to ask git about
// and the indexes whose work tree is not known yet.
func (ig *Ignore) classify(root, absRoot string, paths []string, isDirs []bool, keys []cacheKey, patPaths []string, out []bool) (ask map[string][]int, needTop []int) {
	var pending []int
	for i, p := range paths {
		if p == "" {
			continue
		}
		clean := filepath.Clean(p)
		patPath, below := matchPath(root, clean)
		patPaths[i] = patPath
		if matchAny(ig.o.Patterns, patPath) {
			out[i] = true
			continue
		}
		absP := absClean(clean)
		dirsRoot := ""
		if below {
			dirsRoot = absRoot
		}
		if len(ig.o.Dirs) > 0 && ig.inDirsBelow(dirsRoot, absP) {
			out[i] = true
			continue
		}
		if ig.git == "" {
			out[i] = matchAny(ig.o.Fallback, patPath)
			continue
		}
		keys[i] = cacheKey{path: absP, isDir: isDirAt(isDirs, i)}
		pending = append(pending, i)
	}
	if len(pending) == 0 {
		return nil, nil
	}
	ig.mu.Lock()
	for _, i := range pending {
		k := keys[i]
		if v, ok := ig.cache[k]; ok {
			out[i] = v
			continue
		}
		if top, ok := ig.tops[filepath.Dir(k.path)]; ok {
			if top == "" {
				out[i] = matchAny(ig.o.Fallback, patPaths[i])
			} else {
				if ask == nil {
					ask = map[string][]int{}
				}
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
func (ig *Ignore) resolveTops(needTop []int, keys []cacheKey, patPaths []string, out []bool, ask map[string][]int) map[string][]int {
	for _, i := range needTop {
		top := ig.top(filepath.Dir(keys[i].path))
		if top == "" {
			out[i] = matchAny(ig.o.Fallback, patPaths[i])
			continue
		}
		if ask == nil {
			ask = map[string][]int{}
		}
		ask[top] = append(ask[top], i)
	}
	return ask
}

// askGitBatch asks git check-ignore once per work tree, caches its
// answers if Reset did not run concurrently, and records for each
// queued path whether it is left out; where git cannot say, fallback
// answers.
func (ig *Ignore) askGitBatch(ask map[string][]int, keys []cacheKey, out []bool, fallback func(int) bool, siblings bool, root, absRoot string) {
	for top, idx := range ask {
		items := make([]cacheKey, 0, len(idx))
		for _, i := range idx {
			items = append(items, keys[i])
		}
		gen := ig.gen.Load()
		if siblings {
			items = append(items, ig.uncachedSiblings(root, absRoot, items)...)
		}
		results := ig.checkIgnore(top, items)
		if len(results) > 0 {
			if ig.beforeCache != nil {
				ig.beforeCache()
			}
			ig.mu.Lock()
			if ig.gen.Load() == gen {
				if len(ig.cache) > ignoreCacheMax {
					ig.cache = map[cacheKey]bool{}
				}
				for k, v := range results {
					ig.cache[k] = v
				}
			}
			ig.mu.Unlock()
		}
		for _, i := range idx {
			if v, ok := results[keys[i]]; ok {
				out[i] = v
			} else {
				out[i] = fallback(i)
			}
		}
	}
}

// fixedBelow reports whether the patterns or the directories leave out
// absP (under optional root/absRoot).
func (ig *Ignore) fixedBelow(root, absRoot, absP string) bool {
	patPath, below := matchPath(root, absP)
	if matchAny(ig.o.Patterns, patPath) {
		return true
	}
	if len(ig.o.Dirs) == 0 {
		return false
	}
	dirsRoot := ""
	if below {
		dirsRoot = absRoot
	}
	return ig.inDirsBelow(dirsRoot, absP)
}

// uncachedSiblings returns the entries of the directories of items that
// have no answer yet.
func (ig *Ignore) uncachedSiblings(root, absRoot string, items []cacheKey) []cacheKey {
	seen := make(map[cacheKey]bool, len(items))
	for _, it := range items {
		seen[it] = true
	}
	seenDir := map[string]bool{}
	var out []cacheKey
	for _, it := range items {
		dir := filepath.Dir(it.path)
		if seenDir[dir] {
			continue
		}
		seenDir[dir] = true
		des, _ := os.ReadDir(dir)
		if len(des) == 0 {
			continue
		}
		var candidates []cacheKey
		for _, de := range des {
			s := filepath.Join(dir, de.Name())
			k := cacheKey{path: s, isDir: de.IsDir()}
			if seen[k] || ig.fixedBelow(root, absRoot, s) {
				continue
			}
			seen[k] = true
			candidates = append(candidates, k)
		}
		if len(candidates) == 0 {
			continue
		}
		ig.mu.Lock()
		for _, k := range candidates {
			if _, ok := ig.cache[k]; !ok {
				out = append(out, k)
			}
		}
		ig.mu.Unlock()
	}
	return out
}

// matchAny reports whether a pattern matches an element of p.
func matchAny(patterns []string, p string) bool {
	if len(patterns) == 0 || p == "" {
		return false
	}
	start := 0
	for i := 0; i <= len(p); i++ {
		if i < len(p) && p[i] != '/' && p[i] != filepath.Separator {
			continue
		}
		if el := p[start:i]; el != "" {
			for _, pat := range patterns {
				if ok, _ := path.Match(pat, el); ok {
					return true
				}
			}
		}
		start = i + 1
	}
	return false
}

// top returns the git work tree dir is in, or "". ig.mu must not be held.
func (ig *Ignore) top(dir string) string {
	start := absClean(dir)
	if start == "" {
		return ""
	}
	gen := ig.gen.Load()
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
		// Do not cross a symlink into an enclosing repository: git
		// check-ignore rejects paths beyond a symbolic link, and the
		// symlink may point outside the work tree.
		if fi, err := os.Lstat(d); err == nil && fi.Mode()&os.ModeSymlink != 0 {
			break
		}
		if d == filepath.Dir(d) {
			break
		}
	}
	if len(walked) > 0 {
		if ig.beforeCache != nil {
			ig.beforeCache()
		}
		ig.mu.Lock()
		if ig.gen.Load() == gen {
			if len(ig.tops) > ignoreCacheMax {
				ig.tops = map[string]string{}
			}
			for _, d := range walked {
				ig.tops[d] = top
			}
		}
		ig.mu.Unlock()
	}
	return top
}

// checkIgnore asks git which of items it ignores, by their names
// relative to top, which survive symbolic links in top's own path.
// The returned map contains an entry for every item git answered (true
// if ignored, false if not); items omitted could not be answered by git.
func (ig *Ignore) checkIgnore(top string, items []cacheKey) map[cacheKey]bool {
	bySpec := make(map[string][]cacheKey, len(items))
	specs := make([]string, 0, len(items))
	for _, item := range items {
		target := absClean(item.path)
		rel, err := filepath.Rel(top, target)
		if err != nil {
			continue
		}
		rel = filepath.ToSlash(rel)
		if rel == ".." || strings.HasPrefix(rel, "../") {
			continue
		}
		spec := rel
		if strings.HasPrefix(spec, ":") {
			// Escape leading ":" so git does not parse it as pathspec magic.
			spec = "./" + spec
		}
		if item.isDir && spec != "." {
			spec += "/"
		}
		if _, exists := bySpec[spec]; !exists {
			specs = append(specs, spec)
		}
		bySpec[spec] = append(bySpec[spec], item)
	}
	if len(specs) == 0 {
		return nil
	}

	out, exitCode, err := ig.runCheckIgnore(top, specs)
	if err == nil {
		results := make(map[cacheKey]bool, len(items))
		ig.recordIgnored(specs, out, bySpec, results)
		return results
	}
	if exitCode != 128 {
		ig.logf("git check-ignore in %s failed: %v; using fallback ignore rules", top, err)
		return nil
	}
	if len(specs) == 1 {
		ig.logf("git check-ignore in %s failed for %q: %v; using fallback ignore rules", top, specs[0], err)
		return nil
	}
	// Exit 128 may mean the whole repository is unusable, or only one bad
	// pathspec (e.g. beyond a symlink) poisoned the batch. Probe "." first
	// so a broken repo fails in one extra call instead of bisecting all.
	if _, _, probeErr := ig.runCheckIgnore(top, []string{"."}); probeErr != nil {
		ig.logf("git check-ignore in %s failed: %v; using fallback ignore rules", top, err)
		return nil
	}
	results := make(map[cacheKey]bool, len(items))
	mid := len(specs) / 2
	ig.checkIgnoreBisect(top, specs[:mid], bySpec, results)
	ig.checkIgnoreBisect(top, specs[mid:], bySpec, results)
	return results
}

func (ig *Ignore) checkIgnoreBisect(top string, specs []string, bySpec map[string][]cacheKey, results map[cacheKey]bool) {
	out, exitCode, err := ig.runCheckIgnore(top, specs)
	if err == nil {
		ig.recordIgnored(specs, out, bySpec, results)
		return
	}
	if exitCode != 128 {
		ig.logf("git check-ignore in %s failed: %v; using fallback ignore rules", top, err)
		return
	}
	if len(specs) == 1 {
		ig.logf("git check-ignore in %s failed for %q: %v; using fallback ignore rules", top, specs[0], err)
		return
	}
	mid := len(specs) / 2
	ig.checkIgnoreBisect(top, specs[:mid], bySpec, results)
	ig.checkIgnoreBisect(top, specs[mid:], bySpec, results)
}

func (ig *Ignore) runCheckIgnore(top string, specs []string) (out []byte, exitCode int, err error) {
	var in bytes.Buffer
	for _, spec := range specs {
		in.WriteString(spec)
		in.WriteByte(0)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, ig.git, "-C", top, "check-ignore", "--stdin", "-z")
	cmd.Stdin = &in
	out, err = cmd.Output()
	if err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			code := ee.ExitCode()
			// Status 1 is git's "none of them".
			if code == 1 {
				return out, 1, nil
			}
			return nil, code, err
		}
		return nil, -1, err
	}
	return out, 0, nil
}

func (ig *Ignore) recordIgnored(specs []string, out []byte, bySpec map[string][]cacheKey, results map[cacheKey]bool) {
	for _, spec := range specs {
		for _, k := range bySpec[spec] {
			results[k] = false
		}
	}
	for name := range bytes.SplitSeq(out, []byte{0}) {
		if len(name) == 0 {
			continue
		}
		if keys, found := bySpec[string(name)]; found {
			for _, k := range keys {
				results[k] = true
			}
		}
	}
}
