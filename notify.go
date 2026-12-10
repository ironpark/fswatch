package fswatch

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

// A source is the operating system's word that something below a set of
// directories changed. It only wakes the scan, which decides what changed
// by the paths' stamps: a source may report a path twice, report paths
// nobody asked about, or lose events, which it says, and the scan still
// sees the truth. Each platform has one, in notify_*.go; where none works
// the watcher polls.
type source interface {
	// watch replaces the directories whose entries are of interest. A
	// source watches each directory once, never each file in it, and may
	// watch more, such as the whole tree below each.
	watch(dirs []string) error
	// wake receives a value when take has something to return.
	wake() <-chan struct{}
	// take returns the paths reported since the last take. all reports
	// that events were lost, so that anything may have changed; err, that
	// the source no longer works and the watcher must poll.
	take() (paths []string, all bool, err error)
	// close releases the source's handles and ends its goroutines before
	// it returns.
	close()
}

// A parentWatcher is a source that distinguishes directories whose
// entries are watched recursively from root-parent directories watched
// only for a root appearing or disappearing, never for unrelated sibling
// subtrees.
type parentWatcher interface {
	watchWithParents(dirs, parents []string) error
}

// A treeRootSource is a source that watches whole directory subtrees from
// their roots (FSEvents on macOS, ReadDirectoryChangesW on Windows), so a
// recursive Watcher only needs to pass root directories rather than every
// discovered subdirectory.
type treeRootSource interface {
	watchesSubtrees() bool
	// watchesExistingRootDeletion reports whether watching an existing
	// directory root directly already reports its deletion/replacement
	// without needing its parent directory watched too.
	watchesExistingRootDeletion() bool
}

// queueCap bounds the paths a queue holds between takes; past it the
// queue reports that events were lost, which costs one full rescan.
const queueCap = 4096

// queue holds what a source reported until the watcher takes it. The
// platform code pushes from whatever thread it is called on and never
// blocks.
type queue struct {
	mu      sync.Mutex
	paths   []string
	all     bool
	allFlag atomic.Bool
	err     error
	ch      chan struct{}
}

func newQueue() queue { return queue{ch: make(chan struct{}, 1)} }

func (q *queue) isAll() bool { return q.allFlag.Load() }

func (q *queue) push(path string) {
	if q.allFlag.Load() {
		return
	}
	q.mu.Lock()
	q.pushLocked(path)
	q.mu.Unlock()
	q.signal()
}

func (q *queue) pushBatch(paths []string) {
	if len(paths) == 0 || q.allFlag.Load() {
		return
	}
	q.mu.Lock()
	for _, p := range paths {
		if q.all {
			break
		}
		q.pushLocked(p)
	}
	q.mu.Unlock()
	q.signal()
}

func (q *queue) pushLocked(path string) {
	switch {
	case q.all:
		// Already overflowed; ignore further paths until take().
	case len(q.paths) > 0 && q.paths[len(q.paths)-1] == path:
		// The same file again, as a write in steps reports it.
	case len(q.paths) < queueCap:
		q.paths = append(q.paths, path)
	default:
		q.all = true
		q.allFlag.Store(true)
	}
}

// lost says that events were dropped.
func (q *queue) lost() {
	q.mu.Lock()
	q.all = true
	q.allFlag.Store(true)
	q.mu.Unlock()
	q.signal()
}

// fail says that the source stopped working.
func (q *queue) fail(err error) {
	q.mu.Lock()
	if q.err == nil {
		q.err = err
	}
	q.mu.Unlock()
	q.signal()
}

func (q *queue) signal() {
	select {
	case q.ch <- struct{}{}:
	default:
	}
}

func (q *queue) wake() <-chan struct{} { return q.ch }

func (q *queue) take() ([]string, bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	p, all, err := q.paths, q.all, q.err
	q.paths, q.all = nil, false
	q.allFlag.Store(false)
	return p, all, err
}

// roots returns the fewest directories whose trees hold every one of dirs:
// dirs without those below another of them. A directory reached through a
// symbolic link below its lexical ancestor is kept, so recursive sources
// watch the link's target and rewrite its paths back through the link.
func roots(dirs []string) []string {
	s := make([]string, 0, len(dirs))
	for _, d := range dirs {
		if d != "" {
			s = append(s, filepath.Clean(d))
		}
	}
	slices.SortFunc(s, comparePath)
	s = slices.Compact(s)

	type rootEntry struct {
		path string
		real string
	}
	var out []string
	var stack []rootEntry
	cache := make(map[string]string)
	for _, d := range s {
		for len(stack) > 0 && !within(stack[len(stack)-1].path, d) {
			stack = stack[:len(stack)-1]
		}
		if len(stack) > 0 {
			top := &stack[len(stack)-1]
			if top.real == "" {
				top.real = resolveRootPath(top.path, cache)
			}
			dReal := resolveRootPath(d, cache)
			if rel, ok := relBelow(top.path, d); ok && dReal == filepath.Join(top.real, rel) {
				continue
			}
			out = append(out, d)
			stack = append(stack, rootEntry{path: d, real: dReal})
			continue
		}
		out = append(out, d)
		stack = append(stack, rootEntry{path: d})
	}
	slices.Sort(out)
	return out
}

// comparePath orders paths so every ancestor immediately precedes all of
// its descendants with no unrelated path in between: relative paths below
// "." group together with "." first, and the path separator ranks below
// every other byte so "/a/b/c" precedes "/a/b-c".
func comparePath(a, b string) int {
	if a == b {
		return 0
	}
	aRel := within(".", a)
	bRel := within(".", b)
	if aRel != bRel {
		if aRel {
			return -1
		}
		return 1
	}
	if a == "." {
		return -1
	}
	if b == "." {
		return 1
	}
	n := min(len(a), len(b))
	for i := range n {
		if a[i] == b[i] {
			continue
		}
		if a[i] == filepath.Separator {
			return -1
		}
		if b[i] == filepath.Separator {
			return 1
		}
		if a[i] < b[i] {
			return -1
		}
		return 1
	}
	if len(a) < len(b) {
		return -1
	}
	return 1
}

// resolveRootPath returns the symlink-resolved absolute path of p,
// caching resolved parents so deep trees avoid repeated walks from root.
func resolveRootPath(p string, cache map[string]string) string {
	if r, ok := cache[p]; ok {
		return r
	}
	abs := p
	if !filepath.IsAbs(p) {
		if a, err := filepath.Abs(p); err == nil {
			abs = a
		}
	}
	if r, ok := cache[abs]; ok {
		cache[p] = r
		return r
	}
	if parent := filepath.Dir(abs); parent != abs {
		if pr, ok := cache[parent]; ok {
			if fi, err := os.Lstat(abs); err != nil || fi.Mode()&os.ModeSymlink == 0 {
				r := filepath.Join(pr, filepath.Base(abs))
				cache[p] = r
				cache[abs] = r
				return r
			}
		}
	}
	r := evalExistingSymlinks(abs)
	cache[p] = r
	cache[abs] = r
	return r
}

// evalExistingSymlinks resolves symbolic links in path, or in its longest
// existing ancestor when path itself does not exist yet.
func evalExistingSymlinks(path string) string {
	var tail []string
	for cur := path; ; {
		if rp, err := filepath.EvalSymlinks(cur); err == nil {
			for i := len(tail) - 1; i >= 0; i-- {
				rp = filepath.Join(rp, tail[i])
			}
			return rp
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return path
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

// within reports whether path is dir or below it.
func within(dir, path string) bool {
	if dir == "" || path == "" {
		return false
	}
	if path == dir {
		return true
	}
	if dir == "." {
		if filepath.IsAbs(path) || filepath.VolumeName(path) != "" || os.IsPathSeparator(path[0]) {
			return false
		}
		return path != ".." && !strings.HasPrefix(path, ".."+string(filepath.Separator))
	}
	if filepath.VolumeName(dir) != filepath.VolumeName(path) {
		return false
	}
	if !strings.HasPrefix(path, dir) {
		return false
	}
	return strings.HasSuffix(dir, string(filepath.Separator)) || path[len(dir)] == filepath.Separator
}

// A pathFilterSetter is a source (FSEvents on macOS, ReadDirectoryChangesW
// on Windows) that follows whole trees and so is told of every path below
// its roots, wanted or not. setPathFilter gives it fn, asked on the
// callback's own thread about each path before it is queued: true drops
// the path, so that a burst below an ignored directory such as
// node_modules neither wakes the watcher nor overflows the queue into a
// full rescan. fn must not block, take locks the watcher holds, or make
// system calls; nil filters nothing.
type pathFilterSetter interface {
	setPathFilter(fn func(path string) bool)
}

// rootSnapshot is an immutable, sorted, cleaned list of roots that a path
// filter reads without a lock; the loop that owns the source replaces it
// whenever the roots change.
type rootSnapshot struct {
	p atomic.Pointer[[]string]
}

func (r *rootSnapshot) store(roots []string) {
	rs := make([]string, 0, len(roots))
	for _, d := range roots {
		if d != "" {
			rs = append(rs, filepath.Clean(d))
		}
	}
	slices.Sort(rs)
	rs = slices.Compact(rs)
	r.p.Store(&rs)
}

func (r *rootSnapshot) load() []string {
	if p := r.p.Load(); p != nil {
		return *p
	}
	return nil
}

// fixedPatternFilter returns a path filter for a pathFilterSetter that
// drops a path when one of ig's fixed patterns matches an element of it
// below the most specific root in roots. It uses ig.patterns alone, which
// never change, never the fallback patterns, the directories or git, so it
// takes no lock and makes no system call, and what it drops the watcher
// would ignore whatever else changed. It keeps a root itself, a path
// below no root, a path that holds a root below it (a root's parent
// watched for the root appearing), and a git ignore rules file, which
// resets the rules when it changes even inside an ignored .git. It
// returns nil when ig has no fixed patterns.
func fixedPatternFilter(ig *Ignore, roots *rootSnapshot) func(path string) bool {
	if ig == nil || ig.patterns.empty() {
		return nil
	}
	ps := &ig.patterns
	git := ig.usesGit()
	return func(p string) bool {
		if p == "" {
			return false
		}
		rs := roots.load()
		if len(rs) == 0 {
			return false
		}
		p = filepath.Clean(p)
		best := bestRoot(rs, p)
		if best == "" {
			return false
		}
		rel, ok := relBelow(best, p)
		if !ok || rel == "" || !ps.matchPath(rel) {
			return false
		}
		if hasRootBelow(rs, p) {
			return false
		}
		if git && isGitIgnoreFile(p) {
			return false
		}
		return true
	}
}

// hasRootBelow reports whether sorted rs holds a path strictly below p.
func hasRootBelow(rs []string, p string) bool {
	prefix := p
	if !strings.HasSuffix(prefix, string(filepath.Separator)) {
		prefix += string(filepath.Separator)
	}
	i, _ := slices.BinarySearch(rs, prefix)
	return i < len(rs) && strings.HasPrefix(rs[i], prefix)
}
