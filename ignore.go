package fswatch

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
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

// normalizeIgnorer converts typed-nil (*Ignore)(nil) and IgnoreFunc(nil)
// into a true nil Ignorer so fast paths checking Ignore == nil trigger.
func normalizeIgnorer(ig Ignorer) Ignorer {
	switch v := ig.(type) {
	case nil:
		return nil
	case *Ignore:
		if v == nil {
			return nil
		}
	case IgnoreFunc:
		if v == nil {
			return nil
		}
	}
	return ig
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

// IgnorePath pairs a path with whether it is a directory for [Ignore.IgnoreAll].
type IgnorePath struct {
	Path  string
	IsDir bool
}

// IgnoreOptions configure an [Ignore].
type IgnoreOptions struct {
	// Defaults includes [DefaultPatterns] in addition to Patterns.
	Defaults bool
	// Patterns are matched, with path.Match, against each single path
	// element (not a multi-segment path): a match leaves out the path and
	// all below it, wherever the element is. Patterns must not contain '/'.
	Patterns []string
	// Dirs are directories left out with all below them, such as a
	// build's output.
	Dirs []string
	// Git also leaves out what git ignores, by its .gitignore files,
	// .git/info/exclude and core.excludesFile, for a path in a git work
	// tree. Git is asked, with git check-ignore, in bounded batches per
	// work tree. A [Watcher] or [Tree] using an *Ignore resets it
	// automatically when a .gitignore changes; call [Ignore.Reset] for
	// external rules or tracked-index changes.
	Git bool
	// Fallback are single-element patterns, as Patterns, that apply where
	// git's rules do not: without Git, outside a work tree, or where git
	// is not installed or fails. Patterns must not contain '/'.
	Fallback []string
	// Extra, when set, is consulted as an additional [Ignorer] alongside
	// Patterns, Dirs, and Git without sacrificing *Ignore's root-scoping,
	// git batching, or automatic .gitignore cache resets.
	Extra Ignorer
	// Logf, when set, is told when git ignore rules cannot be used and
	// Fallback applies instead.
	Logf func(format string, args ...any)
}

type cacheKey struct {
	path  string
	isDir bool
}

type affixPat struct {
	pre string
	suf string
}

// patternSet holds compiled path-element patterns with fast paths for
// pure literals and single-wildcard prefix/suffix/affix globs.
type patternSet struct {
	exact    map[string]struct{}
	suffixes []string
	prefixes []string
	affixes  []affixPat
	globs    []string
}

func compilePatterns(pats []string) patternSet {
	var ps patternSet
	for _, pat := range pats {
		if pat == "" {
			continue
		}
		if !utf8.ValidString(pat) || strings.ContainsAny(pat, "?[\\") {
			ps.globs = append(ps.globs, pat)
			continue
		}
		star := strings.IndexByte(pat, '*')
		if star < 0 {
			if ps.exact == nil {
				ps.exact = make(map[string]struct{}, len(pats))
			}
			ps.exact[pat] = struct{}{}
			continue
		}
		if strings.IndexByte(pat[star+1:], '*') >= 0 {
			ps.globs = append(ps.globs, pat)
			continue
		}
		switch {
		case star == 0:
			ps.suffixes = append(ps.suffixes, pat[1:])
		case star == len(pat)-1:
			ps.prefixes = append(ps.prefixes, pat[:star])
		default:
			ps.affixes = append(ps.affixes, affixPat{pre: pat[:star], suf: pat[star+1:]})
		}
	}
	return ps
}

func (ps *patternSet) empty() bool {
	return len(ps.exact) == 0 && len(ps.suffixes) == 0 && len(ps.prefixes) == 0 && len(ps.affixes) == 0 && len(ps.globs) == 0
}

func (ps *patternSet) matchElement(el string) bool {
	if el == "" || ps.empty() {
		return false
	}
	if _, ok := ps.exact[el]; ok {
		return true
	}
	for _, suf := range ps.suffixes {
		if strings.HasSuffix(el, suf) {
			return true
		}
	}
	for _, pre := range ps.prefixes {
		if strings.HasPrefix(el, pre) {
			return true
		}
	}
	for _, af := range ps.affixes {
		if len(el) >= len(af.pre)+len(af.suf) && strings.HasPrefix(el, af.pre) && strings.HasSuffix(el, af.suf) {
			return true
		}
	}
	for _, pat := range ps.globs {
		if ok, _ := path.Match(pat, el); ok {
			return true
		}
	}
	return false
}

// matchPath reports whether any pattern in ps matches an element of p.
func (ps *patternSet) matchPath(p string) bool {
	if p == "" || ps.empty() {
		return false
	}
	start := 0
	for i := 0; i <= len(p); i++ {
		if i < len(p) && p[i] != '/' && p[i] != filepath.Separator {
			continue
		}
		if el := p[start:i]; el != "" && ps.matchElement(el) {
			return true
		}
		start = i + 1
	}
	return false
}

// Ignore leaves out paths by their names, by the directories they are
// in, and optionally by what git ignores. It implements [Ignorer]. A
// nil *Ignore leaves out nothing. It is safe for concurrent use.
type Ignore struct {
	o        IgnoreOptions
	patterns patternSet
	fallback patternSet
	git      string // the git program, or "" when not asked or not found
	gen      atomic.Uint64

	// beforeCache, when set, is called just before git results or tops are
	// cached; for tests.
	beforeCache func()
	// pool keeps a git check-ignore process per work tree between
	// queries; nil without git.
	pool *gitPool
	// gitTimeout, when set, replaces gitCallTimeout; for tests.
	gitTimeout time.Duration

	mu sync.Mutex
	// git's answers, keyed by normalized path and isDir, in two
	// generations: cache is filled until it holds ignoreCacheMax/2
	// answers, then becomes prevCache, so the answers used recently
	// survive while the total stays bounded.
	cache     map[cacheKey]bool
	prevCache map[cacheKey]bool
	tops      map[string]string // a normalized directory's git work tree, or ""
	nextSub   uint64
	subs      map[uint64]func()
}

// ignoreCacheMax bounds the answers kept, across both cache generations;
// past it the older generation is forgotten.
const ignoreCacheMax = 50000

// gitCallTimeout bounds one git check-ignore query.
const gitCallTimeout = 5 * time.Second

// gitBatchChunk bounds the number of entries sent to a single git check-ignore
// invocation so large trees stay well within buffer and timeout budgets.
const gitBatchChunk = 4096

// NewIgnore returns the rules opts describes, returning an error if any
// pattern in Patterns or Fallback has invalid [path.Match] syntax or
// contains '/' (patterns match single path elements).
func NewIgnore(opts IgnoreOptions) (*Ignore, error) {
	for _, pat := range opts.Patterns {
		if strings.ContainsRune(pat, '/') {
			return nil, fmt.Errorf("fswatch: invalid ignore pattern %q: must match a single path element (no '/')", pat)
		}
		if _, err := path.Match(pat, ""); err != nil {
			return nil, fmt.Errorf("fswatch: invalid ignore pattern %q: %w", pat, err)
		}
	}
	for _, pat := range opts.Fallback {
		if strings.ContainsRune(pat, '/') {
			return nil, fmt.Errorf("fswatch: invalid fallback ignore pattern %q: must match a single path element (no '/')", pat)
		}
		if _, err := path.Match(pat, ""); err != nil {
			return nil, fmt.Errorf("fswatch: invalid fallback ignore pattern %q: %w", pat, err)
		}
	}
	ig := &Ignore{
		cache: map[cacheKey]bool{},
		tops:  map[string]string{},
	}
	ig.o.Logf = opts.Logf
	ig.o.Extra = normalizeIgnorer(opts.Extra)
	if opts.Defaults {
		ig.o.Defaults = true
		ig.o.Patterns = append(ig.o.Patterns, defaultPatterns...)
	}
	ig.o.Patterns = append(ig.o.Patterns, opts.Patterns...)
	ig.o.Fallback = append([]string(nil), opts.Fallback...)
	ig.patterns = compilePatterns(ig.o.Patterns)
	ig.fallback = compilePatterns(ig.o.Fallback)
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
		} else {
			ig.pool = newGitPool()
			// Stop the resident git processes of an Ignore dropped without
			// Close. The pool does not refer back to ig.
			runtime.AddCleanup(ig, func(p *gitPool) { p.reset(true) }, ig.pool)
		}
	}
	return ig, nil
}

// Close stops the git check-ignore processes ig keeps running between
// queries, which otherwise stop on their own after a few idle seconds.
// ig stays usable: git is then asked with a process per query. Close
// may be called more than once, and always returns nil.
func (ig *Ignore) Close() error {
	if ig != nil && ig.pool != nil {
		ig.pool.reset(true)
	}
	return nil
}

func (ig *Ignore) callTimeout() time.Duration {
	if ig.gitTimeout > 0 {
		return ig.gitTimeout
	}
	return gitCallTimeout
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

func (ig *Ignore) hasExtra() bool {
	return ig != nil && ig.o.Extra != nil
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
	// Stop the resident git processes first, as they may hold the old
	// rules, so no answer cached under the new generation comes from one.
	if ig.pool != nil {
		ig.pool.reset(false)
	}
	ig.mu.Lock()
	ig.cache = map[cacheKey]bool{}
	ig.prevCache = nil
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
		return ig.matchNoGit(path) || (ig.o.Extra != nil && ig.o.Extra.Ignore(path, isDir))
	}
	if ig.o.Extra != nil && ig.o.Extra.Ignore(path, isDir) {
		return true
	}
	return ig.filter("", []string{path}, []bool{isDir}, true)[0]
}

// IgnoreAll reports, for each entry in paths, whether it is left out,
// batching git check-ignore calls per work tree.
func (ig *Ignore) IgnoreAll(paths []IgnorePath) []bool {
	out := make([]bool, len(paths))
	if ig == nil || len(paths) == 0 {
		return out
	}
	if ig.git == "" {
		for i, p := range paths {
			if p.Path != "" {
				out[i] = ig.matchNoGit(p.Path) || (ig.o.Extra != nil && ig.o.Extra.Ignore(p.Path, p.IsDir))
			}
		}
		return out
	}
	ps := make([]string, len(paths))
	ds := make([]bool, len(paths))
	for i, p := range paths {
		ps[i] = p.Path
		ds[i] = p.IsDir
	}
	return ig.filter("", ps, ds, false)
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
		return ig.matchNoGitBelow(root, path) || (ig.o.Extra != nil && ig.o.Extra.Ignore(path, isDir))
	}
	if ig.o.Extra != nil && ig.o.Extra.Ignore(path, isDir) {
		return true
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

	if dirRel != "" && ig.patterns.matchPath(dirRel) {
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

	dirFallback := dirRel != "" && ig.fallback.matchPath(dirRel)
	if ig.git == "" {
		for i, name := range names {
			if name == "" {
				continue
			}
			if ig.patterns.matchElement(name) || dirFallback || ig.fallback.matchElement(name) {
				out[i] = true
				continue
			}
			if hasDirs && ig.inDirsBelow(absRoot, filepath.Join(absDir, name)) {
				out[i] = true
				continue
			}
			if ig.o.Extra != nil && ig.o.Extra.Ignore(filepath.Join(dir, name), isDirAt(isDirs, i)) {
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
		if ig.patterns.matchElement(name) {
			out[i] = true
			continue
		}
		absP := filepath.Join(absDir, name)
		if hasDirs && ig.inDirsBelow(absRoot, absP) {
			out[i] = true
			continue
		}
		d := isDirAt(isDirs, i)
		if ig.o.Extra != nil && ig.o.Extra.Ignore(filepath.Join(dir, name), d) {
			out[i] = true
			continue
		}
		keys[i] = cacheKey{path: absP, isDir: d}
		pending = append(pending, i)
	}
	if len(pending) == 0 {
		return out
	}

	var uncached []int
	ig.mu.Lock()
	dirTop, haveDirTop := ig.tops[absDir]
	for _, i := range pending {
		if v, ok := ig.cachedLocked(keys[i]); ok {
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
		return dirFallback || ig.fallback.matchElement(names[i])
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

// scanDirNoGit filters des directly under dir (below root) without allocating
// intermediate slices or pre-sizing the output map before filtering.
// Caller guarantees ig != nil && !ig.usesGit().
func (ig *Ignore) scanDirNoGit(root, dir string, des []os.DirEntry) map[string]bool {
	if len(des) == 0 {
		return nil
	}
	var (
		dirRel   string
		dirBelow bool
	)
	if root != "" {
		dirRel, dirBelow = relBelow(root, dir)
		if !dirBelow {
			var out map[string]bool
			for _, de := range des {
				p := filepath.Join(dir, de.Name())
				d := de.IsDir()
				if ig.matchNoGitBelow(root, p) || (ig.o.Extra != nil && ig.o.Extra.Ignore(p, d)) {
					continue
				}
				if out == nil {
					out = map[string]bool{}
				}
				out[p] = d
			}
			return out
		}
	} else {
		dirRel = filepath.Clean(dir)
		if dirRel == "." {
			dirRel = ""
		}
	}
	if dirRel != "" && (ig.patterns.matchPath(dirRel) || ig.fallback.matchPath(dirRel)) {
		return nil
	}
	var absRoot, absDir string
	hasDirs := len(ig.o.Dirs) > 0
	if hasDirs {
		absDir = absClean(dir)
		if root != "" {
			absRoot = absClean(root)
		}
		if ig.inDirsBelow(absRoot, absDir) {
			return nil
		}
	}

	var stackKeep [64]int
	keep := stackKeep[:0]
	var keepJoined []string
	sameDir := hasDirs && dir == absDir
	hasExtra := ig.o.Extra != nil
	for i, de := range des {
		name := de.Name()
		if name != "" {
			if ig.patterns.matchElement(name) || ig.fallback.matchElement(name) {
				continue
			}
			var joined string
			if hasDirs {
				joined = filepath.Join(absDir, name)
				if ig.inDirsBelow(absRoot, joined) {
					continue
				}
			}
			if hasExtra {
				p := joined
				if !sameDir || p == "" {
					p = filepath.Join(dir, name)
				}
				if ig.o.Extra.Ignore(p, de.IsDir()) {
					continue
				}
			}
			if sameDir && joined != "" {
				keepJoined = append(keepJoined, joined)
			}
		}
		keep = append(keep, i)
	}
	if len(keep) == 0 {
		return nil
	}
	out := make(map[string]bool, len(keep))
	for j, i := range keep {
		de := des[i]
		var p string
		if sameDir && j < len(keepJoined) && de.Name() != "" {
			p = keepJoined[j]
		} else {
			p = filepath.Join(dir, de.Name())
		}
		out[p] = de.IsDir()
	}
	return out
}

// scanDirsGit reads and filters dirs in batch, grouping uncached git queries
// across all directories by work tree so a whole frontier or relist batch runs
// as few git check-ignore subprocesses as possible.
func (ig *Ignore) scanDirsGit(dirs []dirRoot) []dirListing {
	return ig.scanDirsGitCtx(context.Background(), dirs)
}

func (ig *Ignore) scanDirsGitCtx(ctx context.Context, dirs []dirRoot) []dirListing {
	listings := make([]dirListing, len(dirs))
	if len(dirs) == 0 || ctx.Err() != nil {
		return listings
	}

	type pendingEntry struct {
		dirIdx int
		name   string
		isDir  bool
		key    cacheKey
	}

	hasDirs := len(ig.o.Dirs) > 0
	dirAbs := make([]string, len(dirs))
	dirFallbacks := make([]bool, len(dirs))
	var pending []pendingEntry

	addEntry := func(dirIdx int, name string, absP string, isDir bool) {
		if listings[dirIdx].entries == nil {
			listings[dirIdx].entries = map[string]bool{}
		}
		if absP != "" && dirs[dirIdx].dir == dirAbs[dirIdx] {
			listings[dirIdx].entries[absP] = isDir
		} else {
			listings[dirIdx].entries[filepath.Join(dirs[dirIdx].dir, name)] = isDir
		}
	}

	for i, dr := range dirs {
		if ctx.Err() != nil {
			return listings
		}
		des, err := os.ReadDir(dr.dir)
		if err != nil {
			if !os.IsNotExist(err) {
				listings[i].err = err
			}
			continue
		}
		if len(des) == 0 {
			continue
		}
		var (
			dirRel   string
			dirBelow bool
		)
		if dr.root != "" {
			dirRel, dirBelow = relBelow(dr.root, dr.dir)
			if !dirBelow {
				names := make([]string, len(des))
				isDirs := make([]bool, len(des))
				for j, de := range des {
					names[j] = de.Name()
					isDirs[j] = de.IsDir()
				}
				ignored := ig.ignoredEntries(dr.root, dr.dir, names, isDirs)
				for j, name := range names {
					if !ignored[j] {
						addEntry(i, name, "", isDirs[j])
					}
				}
				continue
			}
		} else {
			dirRel = filepath.Clean(dr.dir)
			if dirRel == "." {
				dirRel = ""
			}
		}
		if dirRel != "" && ig.patterns.matchPath(dirRel) {
			continue
		}
		absDir := absClean(dr.dir)
		dirAbs[i] = absDir
		var absRoot string
		if hasDirs && dr.root != "" {
			absRoot = absClean(dr.root)
		}
		if hasDirs && ig.inDirsBelow(absRoot, absDir) {
			continue
		}
		dirFallbacks[i] = dirRel != "" && ig.fallback.matchPath(dirRel)

		for _, de := range des {
			name := de.Name()
			if name == "" {
				continue
			}
			if ig.patterns.matchElement(name) {
				continue
			}
			absP := filepath.Join(absDir, name)
			if hasDirs && ig.inDirsBelow(absRoot, absP) {
				continue
			}
			d := de.IsDir()
			if ig.o.Extra != nil {
				p := absP
				if dr.dir != absDir {
					p = filepath.Join(dr.dir, name)
				}
				if ig.o.Extra.Ignore(p, d) {
					continue
				}
			}
			pending = append(pending, pendingEntry{
				dirIdx: i,
				name:   name,
				isDir:  d,
				key:    cacheKey{path: absP, isDir: d},
			})
		}
	}

	if len(pending) == 0 {
		return listings
	}

	dirTop := make([]string, len(dirs))
	haveDirTop := make([]bool, len(dirs))
	var uncached []int

	ig.mu.Lock()
	for i := range pending {
		e := pending[i]
		if v, ok := ig.cachedLocked(e.key); ok {
			if !v {
				addEntry(e.dirIdx, e.name, e.key.path, e.isDir)
			}
			continue
		}
		uncached = append(uncached, i)
		if !haveDirTop[e.dirIdx] {
			if top, ok := ig.tops[dirAbs[e.dirIdx]]; ok {
				dirTop[e.dirIdx] = top
				haveDirTop[e.dirIdx] = true
			}
		}
	}
	ig.mu.Unlock()

	if len(uncached) == 0 {
		return listings
	}

	var ask map[string][]int
	for _, idx := range uncached {
		e := pending[idx]
		if !haveDirTop[e.dirIdx] {
			dirTop[e.dirIdx] = ig.top(dirAbs[e.dirIdx])
			haveDirTop[e.dirIdx] = true
		}
		top := dirTop[e.dirIdx]
		if top == "" {
			if !dirFallbacks[e.dirIdx] && !ig.fallback.matchElement(e.name) {
				addEntry(e.dirIdx, e.name, e.key.path, e.isDir)
			}
			continue
		}
		if ask == nil {
			ask = map[string][]int{}
		}
		ask[top] = append(ask[top], idx)
	}

	for top, idxs := range ask {
		for start := 0; start < len(idxs); start += gitBatchChunk {
			if ctx.Err() != nil {
				return listings
			}
			end := min(start+gitBatchChunk, len(idxs))
			chunk := idxs[start:end]
			items := make([]cacheKey, len(chunk))
			for j, idx := range chunk {
				items[j] = pending[idx].key
			}
			gen := ig.gen.Load()
			results := ig.checkIgnoreCtx(ctx, top, items)
			ig.cacheResults(gen, results)
			for _, idx := range chunk {
				e := pending[idx]
				ignored, ok := results[e.key]
				if !ok {
					ignored = dirFallbacks[e.dirIdx] || ig.fallback.matchElement(e.name)
				}
				if !ignored {
					addEntry(e.dirIdx, e.name, e.key.path, e.isDir)
				}
			}
		}
	}

	return listings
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
	if ig.patterns.matchPath(clean) || ig.fallback.matchPath(clean) {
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
	if ig.patterns.matchPath(patPath) || ig.fallback.matchPath(patPath) {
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
		return ig.fallback.matchPath(patPaths[i])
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
		if ig.patterns.matchPath(patPath) {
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
		if ig.o.Extra != nil && ig.o.Extra.Ignore(clean, isDirAt(isDirs, i)) {
			out[i] = true
			continue
		}
		if ig.git == "" {
			out[i] = ig.fallback.matchPath(patPath)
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
		if v, ok := ig.cachedLocked(k); ok {
			out[i] = v
			continue
		}
		if top, ok := ig.tops[filepath.Dir(k.path)]; ok {
			if top == "" {
				out[i] = ig.fallback.matchPath(patPaths[i])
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
			out[i] = ig.fallback.matchPath(patPaths[i])
			continue
		}
		if ask == nil {
			ask = map[string][]int{}
		}
		ask[top] = append(ask[top], i)
	}
	return ask
}

// cachedLocked returns git's cached answer for k, moving an answer from
// the older generation into the newer one. ig.mu must be held.
func (ig *Ignore) cachedLocked(k cacheKey) (ignored, ok bool) {
	if ignored, ok = ig.cache[k]; ok {
		return ignored, true
	}
	if ignored, ok = ig.prevCache[k]; ok {
		delete(ig.prevCache, k)
		if len(ig.cache) >= ignoreCacheMax/2 {
			ig.rotateCacheLocked(0)
		}
		ig.cache[k] = ignored
	}
	return ignored, ok
}

// hasCachedLocked reports whether k has a cached answer, without moving
// it between generations. ig.mu must be held.
func (ig *Ignore) hasCachedLocked(k cacheKey) bool {
	if _, ok := ig.cache[k]; ok {
		return true
	}
	_, ok := ig.prevCache[k]
	return ok
}

// rotateCacheLocked makes the newer cache generation the older one,
// forgetting the older, and starts an empty one sized for n answers.
// ig.mu must be held.
func (ig *Ignore) rotateCacheLocked(n int) {
	ig.prevCache = ig.cache
	ig.cache = make(map[cacheKey]bool, min(n, ignoreCacheMax/2))
}

func (ig *Ignore) cacheResults(gen uint64, results map[cacheKey]bool) {
	if len(results) == 0 {
		return
	}
	if ig.beforeCache != nil {
		ig.beforeCache()
	}
	ig.mu.Lock()
	if ig.gen.Load() == gen {
		const half = ignoreCacheMax / 2
		if ig.cache == nil || len(ig.cache)+len(results) > half {
			ig.rotateCacheLocked(len(results))
		}
		// A single batch larger than a generation keeps only what fits.
		for k, v := range results {
			if len(ig.cache) >= half {
				break
			}
			ig.cache[k] = v
		}
	}
	ig.mu.Unlock()
}

// askGitBatch asks git check-ignore in bounded chunks per work tree, caches
// its answers if Reset did not run concurrently, and records for each
// queued path whether it is left out; where git cannot say, fallback
// answers.
func (ig *Ignore) askGitBatch(ask map[string][]int, keys []cacheKey, out []bool, fallback func(int) bool, siblings bool, root, absRoot string) {
	for top, idxs := range ask {
		for start := 0; start < len(idxs); start += gitBatchChunk {
			end := min(start+gitBatchChunk, len(idxs))
			chunk := idxs[start:end]
			items := make([]cacheKey, 0, len(chunk))
			for _, i := range chunk {
				items = append(items, keys[i])
			}
			gen := ig.gen.Load()
			if siblings {
				sibs := ig.uncachedSiblings(root, absRoot, items)
				if rem := gitBatchChunk - len(items); rem > 0 {
					if len(sibs) > rem {
						sibs = sibs[:rem]
					}
					items = append(items, sibs...)
				}
			}
			results := ig.checkIgnore(top, items)
			ig.cacheResults(gen, results)
			for _, i := range chunk {
				if v, ok := results[keys[i]]; ok {
					out[i] = v
				} else {
					out[i] = fallback(i)
				}
			}
		}
	}
}

// fixedBelow reports whether the patterns or the directories leave out
// absP (under optional root/absRoot).
func (ig *Ignore) fixedBelow(root, absRoot, absP string) bool {
	matchRoot := root
	if absRoot != "" {
		matchRoot = absRoot
	}
	patPath, below := matchPath(matchRoot, absP)
	if ig.patterns.matchPath(patPath) {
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
			if !ig.hasCachedLocked(k) {
				out = append(out, k)
			}
		}
		ig.mu.Unlock()
	}
	return out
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

// ignoredDirsBatch evaluates a batch of candidate directories (each with
// isDir=true) below their respective watched roots, running git check-ignore
// in work-tree batches rather than once per parent directory.
func (ig *Ignore) ignoredDirsBatch(rootFor func(string) string, dirs []string) []bool {
	out := make([]bool, len(dirs))
	if ig == nil || len(dirs) == 0 {
		return out
	}
	if !ig.usesGit() {
		for i, d := range dirs {
			if d != "" {
				out[i] = ig.matchNoGitBelow(rootFor(d), d)
			}
		}
		return out
	}
	byRoot := map[string][]int{}
	for i, d := range dirs {
		if d == "" {
			continue
		}
		r := rootFor(d)
		byRoot[r] = append(byRoot[r], i)
	}
	for r, idxs := range byRoot {
		subPaths := make([]string, len(idxs))
		isDirs := make([]bool, len(idxs))
		for j, idx := range idxs {
			subPaths[j] = dirs[idx]
			isDirs[j] = true
		}
		res := ig.filter(r, subPaths, isDirs, false)
		for j, idx := range idxs {
			out[idx] = res[j]
		}
	}
	return out
}

// checkIgnore asks git which of items it ignores, by their names
// relative to top, which survive symbolic links in top's own path.
// The returned map contains an entry for every item git answered (true
// if ignored, false if not); items omitted could not be answered by git.
func (ig *Ignore) checkIgnore(top string, items []cacheKey) map[cacheKey]bool {
	return ig.checkIgnoreCtx(context.Background(), top, items)
}

func (ig *Ignore) checkIgnoreCtx(ctx context.Context, top string, items []cacheKey) map[cacheKey]bool {
	if ctx.Err() != nil {
		return nil
	}
	bySpec := make(map[string][]cacheKey, len(items))
	specs := make([]string, 0, len(items))
	topHasSep := strings.HasSuffix(top, string(filepath.Separator))
	for _, item := range items {
		var rel string
		if within(top, item.path) {
			if item.path == top {
				rel = "."
			} else if topHasSep {
				rel = item.path[len(top):]
			} else {
				rel = item.path[len(top)+1:]
			}
		} else {
			target := absClean(item.path)
			var err error
			rel, err = filepath.Rel(top, target)
			if err != nil {
				continue
			}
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

	results := make(map[cacheKey]bool, len(items))
	rest := specs
	if n, used, err := ig.checkIgnoreWorker(ctx, top, specs, bySpec, results); used {
		if n == len(specs) {
			return results
		}
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, errGitTimeout) {
			ig.logf("git check-ignore in %s failed: %v; using fallback ignore rules", top, err)
			return results
		}
		// The process ended early, as git does on a pathspec beyond a
		// symbolic link or in a broken repository: keep its answers and
		// ask about the rest one process at a time, isolating bad paths.
		rest = specs[n:]
	}
	if !ig.checkIgnoreOnce(ctx, top, rest, bySpec, results) && ig.pool != nil {
		ig.pool.disable(top)
	}
	if ctx.Err() != nil {
		return nil
	}
	return results
}

// checkIgnoreOnce asks git about specs with a process for the query,
// recording its answers in results. Where the batch fails with status
// 128 it probes the work tree, and if that answers, bisects the batch
// to isolate the paths git refuses. It reports false when git cannot be
// used in top at all.
func (ig *Ignore) checkIgnoreOnce(ctx context.Context, top string, specs []string, bySpec map[string][]cacheKey, results map[cacheKey]bool) bool {
	out, exitCode, err := ig.runCheckIgnoreCtx(ctx, top, specs)
	if err == nil {
		ig.recordIgnored(specs, out, bySpec, results)
		return true
	}
	if ctx.Err() != nil {
		return true
	}
	if exitCode != 128 {
		ig.logf("git check-ignore in %s failed: %v; using fallback ignore rules", top, err)
		return false
	}
	if len(specs) == 1 {
		ig.logf("git check-ignore in %s failed for %q: %v; using fallback ignore rules", top, specs[0], err)
		return true
	}
	// Exit 128 may mean the whole repository is unusable, or only one bad
	// pathspec (e.g. beyond a symlink) poisoned the batch. Probe "." first
	// so a broken repo fails in one extra call instead of bisecting all.
	if _, _, probeErr := ig.runCheckIgnoreCtx(ctx, top, []string{"."}); probeErr != nil {
		if ctx.Err() == nil {
			ig.logf("git check-ignore in %s failed: %v; using fallback ignore rules", top, err)
		}
		return false
	}
	mid := len(specs) / 2
	ig.checkIgnoreBisectCtx(ctx, top, specs[:mid], bySpec, results)
	ig.checkIgnoreBisectCtx(ctx, top, specs[mid:], bySpec, results)
	return true
}

func (ig *Ignore) checkIgnoreBisectCtx(ctx context.Context, top string, specs []string, bySpec map[string][]cacheKey, results map[cacheKey]bool) {
	if ctx.Err() != nil {
		return
	}
	out, exitCode, err := ig.runCheckIgnoreCtx(ctx, top, specs)
	if err == nil {
		ig.recordIgnored(specs, out, bySpec, results)
		return
	}
	if ctx.Err() != nil {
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
	ig.checkIgnoreBisectCtx(ctx, top, specs[:mid], bySpec, results)
	ig.checkIgnoreBisectCtx(ctx, top, specs[mid:], bySpec, results)
}

func (ig *Ignore) runCheckIgnoreCtx(ctx context.Context, top string, specs []string) (out []byte, exitCode int, err error) {
	total := 0
	for _, spec := range specs {
		total += len(spec) + 1
	}
	var in bytes.Buffer
	in.Grow(total)
	for _, spec := range specs {
		in.WriteString(spec)
		in.WriteByte(0)
	}
	runCtx, cancel := context.WithTimeout(ctx, ig.callTimeout())
	defer cancel()
	cmd := exec.CommandContext(runCtx, ig.git, "-C", top, "check-ignore", "--stdin", "-z")
	configureGitCmd(cmd)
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

// Resident git check-ignore processes.
//
// Rather than start git for every batch, an Ignore keeps per work tree a
// "git check-ignore --stdin -z -v -n" process, writes each batch's paths
// to it, and reads one answer per path: four NUL-terminated fields,
// source, line, pattern and the path as written, with an empty pattern
// for a path no rule matches and a pattern starting with "!" for one a
// negated rule keeps. git flushes each answer to a pipe as it is made.
//
// A process is stopped when it was idle for gitWorkerIdle, after
// gitWorkerMaxAge, on Reset and Close, and when a query fails, times out
// or is canceled; the paths it did not answer are then asked one process
// per query, as without the pool.

const (
	// gitWorkerIdle is how long a resident process may sit unused.
	gitWorkerIdle = 5 * time.Second
	// gitWorkerMaxAge bounds how long a process, which reads the index
	// and configuration once, is reused.
	gitWorkerMaxAge = time.Minute
	// gitWorkerMaxIdle bounds the idle processes kept per work tree.
	gitWorkerMaxIdle = 2
	// gitWorkersMax bounds the resident processes of all Ignores.
	gitWorkersMax = 32
)

var (
	gitWorkersLive atomic.Int64

	errGitTimeout  = errors.New("git check-ignore timed out")
	errGitProtocol = errors.New("git check-ignore answered out of order")
)

// gitPool holds an Ignore's resident git processes. It does not refer to
// the Ignore, so that one dropped without Close can be cleaned up.
type gitPool struct {
	// idleFor, when set, replaces gitWorkerIdle; for tests.
	idleFor time.Duration
	spawned atomic.Int64 // processes started; for tests

	mu       sync.Mutex
	gen      uint64 // advanced by reset; a process of an older one is not reused
	closed   bool
	idle     map[string][]*gitWorker // by work tree
	live     map[*gitWorker]struct{} // idle and busy
	noWorker map[string]bool         // work trees where git cannot be used
}

type gitWorker struct {
	pool    *gitPool
	top     string
	gen     uint64
	started time.Time
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	out     *bufio.Reader

	// Guarded by pool.mu.
	busy    bool
	idleSeq uint64
	timer   *time.Timer

	closeOnce sync.Once
	exited    atomic.Bool
}

func newGitPool() *gitPool {
	return &gitPool{
		idle: map[string][]*gitWorker{},
		live: map[*gitWorker]struct{}{},
	}
}

// acquire returns a process for top, started with git if none is idle,
// or nil when the pool cannot provide one.
func (p *gitPool) acquire(git, top string) *gitWorker {
	p.mu.Lock()
	if p.closed || p.noWorker[top] {
		p.mu.Unlock()
		return nil
	}
	if l := p.idle[top]; len(l) > 0 {
		w := l[len(l)-1]
		l[len(l)-1] = nil
		if len(l) == 1 {
			delete(p.idle, top)
		} else {
			p.idle[top] = l[:len(l)-1]
		}
		w.busy = true
		if w.timer != nil {
			w.timer.Stop()
		}
		p.mu.Unlock()
		return w
	}
	gen := p.gen
	p.mu.Unlock()

	if gitWorkersLive.Add(1) > gitWorkersMax {
		gitWorkersLive.Add(-1)
		return nil
	}
	w, err := p.start(git, top)
	if err != nil {
		gitWorkersLive.Add(-1)
		return nil
	}
	w.gen = gen
	p.mu.Lock()
	if p.closed || p.gen != gen {
		// Reset or Close ran while it started: it may hold old rules.
		p.mu.Unlock()
		w.close()
		return nil
	}
	w.busy = true
	p.live[w] = struct{}{}
	p.mu.Unlock()
	return w
}

func (p *gitPool) start(git, top string) (*gitWorker, error) {
	cmd := exec.Command(git, "-C", top, "check-ignore", "--stdin", "-z", "-v", "-n")
	configureGitCmd(cmd)
	cmd.Env = append(os.Environ(), "GIT_FLUSH=1")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	p.spawned.Add(1)
	return &gitWorker{
		pool:    p,
		top:     top,
		started: time.Now(),
		cmd:     cmd,
		stdin:   stdin,
		out:     bufio.NewReaderSize(stdout, 64<<10),
	}, nil
}

// release returns w after a query, keeping it for the next one if
// healthy and still current, and stopping it otherwise.
func (p *gitPool) release(w *gitWorker, healthy bool) {
	p.mu.Lock()
	w.busy = false
	if healthy && !p.closed && w.gen == p.gen &&
		time.Since(w.started) < gitWorkerMaxAge && len(p.idle[w.top]) < gitWorkerMaxIdle {
		p.idle[w.top] = append(p.idle[w.top], w)
		w.idleSeq++
		seq := w.idleSeq
		d := p.idleFor
		if d <= 0 {
			d = gitWorkerIdle
		}
		w.timer = time.AfterFunc(d, func() { p.expire(w, seq) })
		p.mu.Unlock()
		return
	}
	delete(p.live, w)
	p.mu.Unlock()
	w.close()
}

// expire stops w if it is still idle since the release numbered seq.
func (p *gitPool) expire(w *gitWorker, seq uint64) {
	p.mu.Lock()
	if w.busy || w.idleSeq != seq || !p.removeIdleLocked(w) {
		p.mu.Unlock()
		return
	}
	delete(p.live, w)
	p.mu.Unlock()
	w.close()
}

func (p *gitPool) removeIdleLocked(w *gitWorker) bool {
	l := p.idle[w.top]
	i := slices.Index(l, w)
	if i < 0 {
		return false
	}
	l = slices.Delete(l, i, i+1)
	if len(l) == 0 {
		delete(p.idle, w.top)
	} else {
		p.idle[w.top] = l
	}
	return true
}

// disable stops using resident processes in top until the next reset.
func (p *gitPool) disable(top string) {
	p.mu.Lock()
	if p.noWorker == nil {
		p.noWorker = map[string]bool{}
	}
	p.noWorker[top] = true
	p.mu.Unlock()
}

// reset stops every process: idle ones at once, busy ones by killing
// them so their query falls back, their owner then reaping them. With
// closed, no process is started again.
func (p *gitPool) reset(closed bool) {
	p.mu.Lock()
	p.gen++
	if closed {
		p.closed = true
	}
	var idle, busy []*gitWorker
	for w := range p.live {
		if w.busy {
			busy = append(busy, w)
			continue
		}
		if w.timer != nil {
			w.timer.Stop()
		}
		delete(p.live, w)
		idle = append(idle, w)
	}
	clear(p.idle)
	p.noWorker = nil
	p.mu.Unlock()
	for _, w := range busy {
		_ = w.cmd.Process.Kill()
	}
	for _, w := range idle {
		w.close()
	}
}

// stopIdle stops idle resident git processes without closing the pool,
// releasing directory handles (e.g. on Windows) when a Watcher or Tree
// stops running while keeping the Ignore reusable for future Runs.
func (ig *Ignore) stopIdle() {
	if ig == nil || ig.pool == nil {
		return
	}
	ig.pool.stopIdle()
}

func (p *gitPool) stopIdle() {
	p.mu.Lock()
	var idle []*gitWorker
	for w := range p.live {
		if w.busy {
			continue
		}
		if w.timer != nil {
			w.timer.Stop()
		}
		delete(p.live, w)
		idle = append(idle, w)
	}
	clear(p.idle)
	p.mu.Unlock()
	for _, w := range idle {
		w.close()
	}
}

// close stops w and reaps it. Only w's owner, or the pool once w is no
// longer idle nor busy, calls it.
func (w *gitWorker) close() {
	w.closeOnce.Do(func() {
		_ = w.stdin.Close()
		_ = w.cmd.Process.Kill()
		_ = w.cmd.Wait()
		w.exited.Store(true)
		gitWorkersLive.Add(-1)
	})
}

// query writes specs to w and reads its answers in order, calling
// record for each. It returns how many specs were answered, with an
// error if not all were or w cannot be reused. On ctx's cancelation or
// after timeout, w is killed at once.
func (w *gitWorker) query(ctx context.Context, specs []string, timeout time.Duration, record func(i int, ignored bool)) (n int, err error) {
	size := 0
	for _, spec := range specs {
		size += len(spec) + 1
	}
	in := make([]byte, 0, size)
	for _, spec := range specs {
		in = append(in, spec...)
		in = append(in, 0)
	}

	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	proc := w.cmd.Process
	stop := context.AfterFunc(runCtx, func() { _ = proc.Kill() })

	// Write while reading: git answers as it reads, and would block on a
	// full stdout pipe if its answers were not drained.
	written := make(chan error, 1)
	go func() {
		_, err := w.stdin.Write(in)
		written <- err
	}()

	n, err = w.read(specs, record)
	if !stop() && err == nil {
		// Killed after answering: the answers stand, the process does not.
		err = context.Cause(runCtx)
	}
	if err != nil {
		// Unblock the writer, if git stopped reading.
		_ = proc.Kill()
	}
	if werr := <-written; err == nil && werr != nil {
		err = werr
	}
	if err != nil && n < len(specs) {
		switch {
		case ctx.Err() != nil:
			err = ctx.Err()
		case runCtx.Err() != nil:
			err = errGitTimeout
		}
	}
	return n, err
}

func (w *gitWorker) read(specs []string, record func(i int, ignored bool)) (int, error) {
	for i, spec := range specs {
		var ignored bool
		for f := range 4 {
			field, err := w.out.ReadSlice(0)
			if err != nil {
				if err == io.EOF {
					err = io.ErrUnexpectedEOF
				}
				return i, err
			}
			field = field[:len(field)-1]
			switch f {
			case 2: // pattern
				ignored = len(field) > 0 && field[0] != '!'
			case 3: // path, as written
				if string(field) != spec {
					return i, errGitProtocol
				}
			}
		}
		record(i, ignored)
	}
	return len(specs), nil
}

// checkIgnoreWorker asks a resident process of top about specs,
// recording its answers in results. used reports whether one was asked;
// n is how many specs it answered.
func (ig *Ignore) checkIgnoreWorker(ctx context.Context, top string, specs []string, bySpec map[string][]cacheKey, results map[cacheKey]bool) (n int, used bool, err error) {
	p := ig.pool
	if p == nil || ig.git == "" {
		return 0, false, nil
	}
	w := p.acquire(ig.git, top)
	if w == nil {
		return 0, false, nil
	}
	n, err = w.query(ctx, specs, ig.callTimeout(), func(i int, ignored bool) {
		for _, k := range bySpec[specs[i]] {
			results[k] = ignored
		}
	})
	p.release(w, err == nil)
	return n, true, err
}
