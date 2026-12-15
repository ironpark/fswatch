package fswatch

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// A Tree reports that something changed below a set of directories,
// trusting the operating system's notifications alone: it keeps no stamp
// of any path and never scans, so what it costs does not grow with the
// files below, as a recursive [Watcher]'s does, a few hundred bytes a path
// that a home folder of millions makes a gigabyte. It is for a caller
// that reads what changed itself once told, as a source control panel
// runs git status, and only needs to be woken.
//
// Being woken is all it promises: a notification late, doubled or about a
// file nobody cares for wakes it, and one the system loses is reported as
// a change in every directory of the set. Where the system cannot follow
// the set, [Tree.Run] returns [ErrUnwatched], and the caller polls.
//
// macOS and Windows follow a directory's whole tree from the directory
// alone, at no cost per file. Linux's inotify follows one directory at a
// time, so a Tree there watches each directory below the set, but those
// TreeOptions.Ignore leaves out, and gives up past TreeOptions.MaxDirs.
type Tree struct {
	o         TreeOptions
	newSource func(recursive bool, skip func(dir string) bool) (source, error)
	onRewatch func(roots []string) // called after rewatch succeeds; for tests

	mu          sync.Mutex
	roots       []string
	ready       chan struct{} // closed once Run has watches in place (or exits early)
	readyClosed bool
	changed     chan struct{} // Add/Remove/Set's, to Run
	run         sync.Mutex    // held while Run runs
}

// TreeBatch is the directories of a [Tree] where changes occurred.
type TreeBatch struct {
	// Dirs are the directories of the set below which changes occurred,
	// sorted, each once, as given to [Tree.Add] or [Tree.Set]. When
	// watched directories are nested, a change is attributed to the most
	// specific containing root.
	Dirs []string
	// Paths are the changed files the system named in this batch. Empty
	// when Lost is set, because a dropped or overflowed queue would make
	// the list incomplete. Paths is dropped once the batch is sent. The
	// tree still keeps no stamp of the files below it.
	Paths []string
	// At is when the first of them was noticed.
	At time.Time
	// Lost reports that the operating system dropped events, so every
	// directory in the set is included.
	Lost bool
}

// TreeOptions configure a [Tree].
type TreeOptions struct {
	// Ignore reports whether a path below the set is of no interest:
	// a change to it wakes nobody, and on Linux an ignored directory is
	// not watched, with all below it. [DefaultIgnore] and [NewIgnore]
	// return an [Ignorer]; [IgnoreFunc] adapts a plain function. When an
	// [*Ignore] with Git enabled is given, the tree resets it
	// automatically when a .gitignore changes. Intermediate directories
	// pass isDir as true; the changed path itself passes whether it
	// currently exists as a directory (false if removed). Nil leaves
	// nothing out.
	Ignore Ignorer
	// Settle is how long the tree gathers what the system reports before
	// it tells of it, so that a build or a checkout writing thousands of
	// files is told of once. Zero is [DefaultTreeSettle]; [Disabled] (or
	// any negative duration) reports at once without settling.
	Settle time.Duration
	// MaxDirs bounds the directories a Tree watches on Linux, one inotify
	// watch each; past it, Run returns [ErrUnwatched]. Zero or negative
	// is [DefaultTreeMaxDirs]. Elsewhere the system follows a tree whole
	// and it is not counted.
	MaxDirs int
	// Logf, when set, is told notable events such as watch errors. It may
	// be called from multiple goroutines.
	Logf func(format string, args ...any)
	// Tracef, when set, is told decisions the tree makes. It may be called
	// from multiple goroutines.
	Tracef func(format string, args ...any)
	// OnReady, when set, is called once Run has installed its watches and is
	// ready to report changes. It is not called if Run exits early or fails
	// with [ErrUnwatched].
	OnReady func()
}

// The defaults of [TreeOptions].
const (
	DefaultTreeSettle  = 200 * time.Millisecond
	DefaultTreeMaxDirs = 20000
)

// ErrUnwatched is [Tree.Run]'s error when the system cannot follow the
// set: it has no notifications, it ran out of them, or, on Linux, the set
// has more directories than [TreeOptions.MaxDirs]. The caller then looks
// for changes itself, as by polling.
var ErrUnwatched = errors.New("fswatch: the system cannot follow these directories")

// NewTree returns a tree watcher of nothing yet; [Tree.Add] or [Tree.Set]
// gives it directories.
func NewTree(opts TreeOptions) *Tree {
	opts.Ignore = normalizeIgnorer(opts.Ignore)
	if opts.Settle == 0 {
		opts.Settle = DefaultTreeSettle
	}
	if opts.MaxDirs <= 0 {
		opts.MaxDirs = DefaultTreeMaxDirs
	}
	return &Tree{
		o:       opts,
		ready:   make(chan struct{}),
		changed: make(chan struct{}, 1),
	}
}

// Add follows dirs as well. Empty strings are ignored. It may be called
// from any goroutine, before Run or while it runs.
func (t *Tree) Add(dirs ...string) {
	t.mu.Lock()
	rs := slices.Clone(t.roots)
	for _, d := range dirs {
		if d != "" {
			rs = append(rs, filepath.Clean(d))
		}
	}
	slices.Sort(rs)
	rs = slices.Compact(rs)
	changed := !slices.Equal(rs, t.roots)
	if changed {
		t.roots = rs
	}
	t.mu.Unlock()
	if changed {
		t.notifyChanged()
	}
}

// Remove stops following dirs. Empty strings are ignored. It may be
// called from any goroutine, before Run or while it runs.
func (t *Tree) Remove(dirs ...string) {
	drop := make(map[string]bool, len(dirs))
	for _, d := range dirs {
		if d != "" {
			drop[filepath.Clean(d)] = true
		}
	}
	if len(drop) == 0 {
		return
	}
	t.mu.Lock()
	rs := make([]string, 0, len(t.roots))
	for _, r := range t.roots {
		if !drop[r] {
			rs = append(rs, r)
		}
	}
	changed := len(rs) != len(t.roots)
	if changed {
		t.roots = rs
	}
	t.mu.Unlock()
	if changed {
		t.notifyChanged()
	}
}

// Set makes dirs the directories whose trees are followed and returns
// those newly added, sorted. Empty strings are ignored. It may be called
// from any goroutine, before Run or while it runs.
func (t *Tree) Set(dirs []string) (added []string) {
	rs := make([]string, 0, len(dirs))
	for _, d := range dirs {
		if d != "" {
			rs = append(rs, filepath.Clean(d))
		}
	}
	slices.Sort(rs)
	rs = slices.Compact(rs)
	t.mu.Lock()
	for _, r := range rs {
		if _, ok := slices.BinarySearch(t.roots, r); !ok {
			added = append(added, r)
		}
	}
	changed := !slices.Equal(rs, t.roots)
	if changed {
		t.roots = rs
	}
	t.mu.Unlock()
	if changed {
		t.notifyChanged()
	}
	return added
}

// Len returns the number of root directories currently in the set.
func (t *Tree) Len() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.roots)
}

// Roots returns a sorted copy of the root directories currently in the set.
func (t *Tree) Roots() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.roots)
}

func (t *Tree) logf(format string, args ...any) {
	if t.o.Logf != nil {
		t.o.Logf(format, args...)
	}
}

func (t *Tree) tracef(format string, args ...any) {
	if t.o.Tracef != nil {
		t.o.Tracef(format, args...)
	}
}

func (t *Tree) notifyChanged() {
	select {
	case t.changed <- struct{}{}:
	default:
	}
}

// Ready returns a channel that is closed once [Tree.Run] has installed
// its watches and is ready to report changes, or when Run returns early.
// Once Run has returned, Ready returns a new channel for the next Run.
//
// Callers waiting on Ready should capture the channel before starting
// Run and select alongside ctx.Done() (or Run's return), so an early
// failure such as [ErrUnwatched] before Ready is called cannot observe
// the next Run's unclosed channel. For a callback invoked only on
// successful startup, set [TreeOptions.OnReady].
func (t *Tree) Ready() <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.ready
}

func (t *Tree) markReady() {
	t.mu.Lock()
	if !t.readyClosed {
		close(t.ready)
		t.readyClosed = true
	}
	t.mu.Unlock()
}

func (t *Tree) finishRun() {
	t.mu.Lock()
	var unclosed chan struct{}
	if !t.readyClosed {
		unclosed = t.ready
	}
	t.ready = make(chan struct{})
	t.readyClosed = false
	t.mu.Unlock()
	if unclosed != nil {
		close(unclosed)
	}
}

// Run follows the trees until ctx is done, sending on out, each time
// something changed, a [TreeBatch] naming the directories of the set it
// changed below, as Add or Set gave them. Changes made while nobody
// receives join those waiting to be sent. Run does not close out. It
// returns nil once ctx is done, or an error wrapping [ErrUnwatched] when
// the system cannot follow the set, having closed what it opened. Only
// one Run may run at a time.
func (t *Tree) Run(ctx context.Context, out chan<- TreeBatch) error {
	t.run.Lock()
	defer t.run.Unlock()
	defer t.finishRun()
	if ctx.Err() != nil {
		return nil
	}
	var ignoreSub uint64
	if ig := t.ignoreRules(); ig != nil {
		subID, unsub := ig.onReset(t.notifyChanged)
		ignoreSub = subID
		defer func() {
			unsub()
			ig.stopIdle()
		}()
	}
	open := t.newSource
	if open == nil {
		open = newSource
	}
	src, err := open(true, func(dir string) bool {
		return t.ignoredBelow(t.rootFor(dir), dir, true)
	})
	if err != nil {
		return fmt.Errorf("%w: %w", ErrUnwatched, err)
	}
	l := &treeLoop{t: t, src: src, pending: map[string]bool{}, ignoreSub: ignoreSub}
	if pf, ok := src.(pathFilterSetter); ok {
		if fn := fixedPatternFilter(t.ignoreRules(), &l.filterRoots); fn != nil {
			pf.setPathFilter(fn)
		}
	}
	if bs, ok := src.(batchSkipper); ok {
		if ig := t.ignoreRules(); ig != nil && ig.usesGit() {
			bs.setSkipBatch(func(dirs []string) []bool {
				return ig.ignoredDirsBatch(t.rootFor, dirs)
			})
		}
	}
	defer src.close()

	if t.o.Settle > 0 {
		l.timer = time.NewTimer(t.o.Settle)
		l.timer.Stop()
		defer l.timer.Stop()
	}
	// Drain any queued change signal from Add/Set calls made before Run
	// so the loop does not immediately rewatch the same roots twice.
	select {
	case <-t.changed:
	default:
	}
	if err := l.rewatch(); err != nil {
		return err
	}
	t.markReady()
	if t.o.OnReady != nil {
		t.o.OnReady()
	}
	for {
		send, batch := l.sendable(out)
		var err error
		select {
		case <-ctx.Done():
			return nil
		case send <- batch:
			clear(l.pending)
			l.paths = nil
			l.at = time.Time{}
			l.lost = false
			l.cached = TreeBatch{}
			l.dirty = false
		case <-t.changed:
			err = l.rewatch()
		case <-src.wake():
			err = l.woken()
		case <-l.settle:
			err = l.onSettle()
		}
		if err != nil {
			return err
		}
	}
}

// Batches runs t until ctx is done, the caller stops iterating, or the
// system cannot follow the set, yielding each [TreeBatch]. It is a
// range-over-func wrapper around [Tree.Run], as [Watcher.Batches] is
// around [Watcher.Run]: however the loop ends, by break, by ctx, or by
// Run failing, Run has returned and closed every handle it opened before
// the range statement completes. errFn then returns what Run returned:
// nil once ctx is done or the loop broke off, or an error wrapping
// [ErrUnwatched], and the caller polls. errFn is safe to call from any
// goroutine; before the sequence has run it returns nil, and each range
// over the sequence runs Run anew and replaces what errFn returns.
func (t *Tree) Batches(ctx context.Context) (batches iter.Seq[TreeBatch], errFn func() error) {
	var mu sync.Mutex
	var runErr error
	batches = func(yield func(TreeBatch) bool) {
		mu.Lock()
		runErr = nil
		mu.Unlock()
		runCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		out := make(chan TreeBatch)
		done := make(chan struct{})
		go func() {
			defer close(done)
			err := t.Run(runCtx, out)
			mu.Lock()
			runErr = err
			mu.Unlock()
		}()
		defer func() {
			cancel()
			<-done
		}()
		for {
			select {
			case b := <-out:
				if !yield(b) {
					return
				}
			case <-done:
				return
			}
		}
	}
	errFn = func() error {
		mu.Lock()
		defer mu.Unlock()
		return runErr
	}
	return batches, errFn
}

// treeLoop is the state of one [Tree.Run]: the source it follows, the
// directories of the set it watches, the ones changed and not yet sent,
// and the settle timer.
type treeLoop struct {
	t         *Tree
	src       source
	roots     []string
	pending   map[string]bool
	paths     []string
	at        time.Time
	lost      bool
	cached    TreeBatch
	dirty     bool
	ignoreSub uint64
	timer     *time.Timer
	settle    <-chan time.Time // the timer's channel while it runs, else nil
	// filterRoots is the roots as the source's path filter reads them,
	// without a lock, from the system's callback thread.
	filterRoots rootSnapshot
}

// rewatch has the source follow the directories Set gave last.
func (l *treeLoop) rewatch() error {
	l.t.mu.Lock()
	l.roots = l.t.roots
	l.t.mu.Unlock()
	l.filterRoots.store(l.roots)
	if len(l.pending) > 0 {
		for r := range l.pending {
			if _, ok := slices.BinarySearch(l.roots, r); !ok {
				delete(l.pending, r)
				l.dirty = true
			}
		}
		if len(l.pending) == 0 {
			l.paths = nil
			l.at = time.Time{}
			l.lost = false
			l.cached = TreeBatch{}
			l.dirty = false
		} else if len(l.paths) > 0 {
			kept := l.paths[:0]
			for _, p := range l.paths {
				if r := bestRoot(l.roots, filepath.Clean(p)); r != "" && l.pending[r] {
					kept = append(kept, p)
				}
			}
			l.paths = kept
			l.dirty = true
		}
	}
	if l.t.newSource == nil {
		for _, r := range l.roots {
			fi, err := os.Stat(r)
			if err != nil {
				return fmt.Errorf("%w: %w", ErrUnwatched, err)
			}
			if !fi.IsDir() {
				return fmt.Errorf("%w: %s is not a directory", ErrUnwatched, r)
			}
		}
	}
	var err error
	if ts, ok := l.src.(treeSource); ok {
		err = ts.watchTrees(l.roots, l.t.o.MaxDirs)
	} else {
		err = l.src.watch(l.roots)
	}
	if err != nil {
		return fmt.Errorf("%w: %w", ErrUnwatched, err)
	}
	if l.t.onRewatch != nil {
		l.t.onRewatch(slices.Clone(l.roots))
	}
	return nil
}

// sendable is the channel and batch to send: what already settled and is
// waiting to be delivered, else a nil channel that is never ready. Sending
// already-settled roots is not blocked by a subsequent settle timer for
// newer wakes, matching Watcher's outbox behavior.
func (l *treeLoop) sendable(out chan<- TreeBatch) (chan<- TreeBatch, TreeBatch) {
	if len(l.pending) == 0 {
		return nil, TreeBatch{}
	}
	if l.dirty || len(l.cached.Dirs) == 0 {
		var paths []string
		if !l.lost {
			paths = slices.Clone(l.paths)
			slices.Sort(paths)
			paths = slices.Compact(paths)
		}
		l.cached = TreeBatch{
			Dirs:  slices.Sorted(maps.Keys(l.pending)),
			Paths: paths,
			At:    l.at,
			Lost:  l.lost,
		}
		l.dirty = false
	}
	return out, l.cached
}

// woken starts the settle timer, if it does not run: the system reported
// changes, which are given time to finish landing.
func (l *treeLoop) woken() error {
	if l.t.o.Settle < 0 {
		return l.onSettle()
	}
	if l.settle == nil {
		l.timer.Reset(l.t.o.Settle)
		l.settle = l.timer.C
	}
	return nil
}

// onSettle takes what the system gathered in the settle time and marks the
// directories of the set that it changed below.
func (l *treeLoop) onSettle() error {
	l.settle = nil
	paths, all, err := l.src.take()
	now := time.Now()
	switch {
	case err != nil:
		l.t.logf("tree source error: %v", err)
		return fmt.Errorf("%w: %w", ErrUnwatched, err)
	case all:
		l.t.tracef("tree: system lost events; marking all %d roots", len(l.roots))
		if ig := l.t.ignoreRules(); ig != nil && ig.usesGit() {
			ig.resetFrom(l.ignoreSub)
			if err := l.rewatch(); err != nil {
				return err
			}
		}
		if len(l.roots) > 0 {
			l.lost = true
			l.paths = nil
			if l.at.IsZero() {
				l.at = now
			}
			for _, r := range l.roots {
				l.pending[r] = true
			}
			l.dirty = true
		}
	default:
		if ig := l.t.ignoreRules(); ig != nil && ig.usesGit() {
			for _, p := range paths {
				if l.t.gitIgnoreAffects(ig, l.roots, p) {
					ig.resetFrom(l.ignoreSub)
					if err := l.rewatch(); err != nil {
						return err
					}
					break
				}
			}
		}
		if l.lost {
			break
		}
		for _, p := range paths {
			if p == "" {
				continue
			}
			clean := filepath.Clean(p)
			best := bestRoot(l.roots, clean)
			if best == "" {
				continue
			}
			if _, ok := l.t.rootOfCleaned(best, clean); !ok {
				continue
			}
			if l.at.IsZero() {
				l.at = now
			}
			l.paths = append(l.paths, clean)
			l.dirty = true
			if !l.pending[best] {
				l.pending[best] = true
			}
		}
	}
	return nil
}

// bestRoot returns the most specific directory in sorted, cleaned roots that
// contains cleaned path.
func bestRoot(roots []string, path string) string {
	n := len(roots)
	if n == 0 || path == "" {
		return ""
	}
	if n <= 4 {
		best := ""
		for _, r := range roots {
			if within(r, path) && (best == "" || (r != best && within(best, r))) {
				best = r
			}
		}
		return best
	}
	if _, ok := slices.BinarySearch(roots, path); ok {
		return path
	}
	volLen := len(filepath.VolumeName(path))
	for i := len(path) - 1; i >= 0; i-- {
		if path[i] != filepath.Separator {
			continue
		}
		if i == 0 {
			if cand := path[:1]; within(cand, path) {
				if _, ok := slices.BinarySearch(roots, cand); ok {
					return cand
				}
			}
			break
		}
		if volLen > 0 && i == volLen {
			if cand := path[:i+1]; within(cand, path) {
				if _, ok := slices.BinarySearch(roots, cand); ok {
					return cand
				}
			}
		}
		if cand := path[:i]; within(cand, path) {
			if _, ok := slices.BinarySearch(roots, cand); ok {
				return cand
			}
		}
	}
	if within(".", path) {
		if _, ok := slices.BinarySearch(roots, "."); ok {
			return "."
		}
	}
	return ""
}

// gitIgnoreAffects reports whether path is a git ignore rules file within
// roots that is not excluded below its watched root.
func (t *Tree) gitIgnoreAffects(ig *Ignore, roots []string, path string) bool {
	if path == "" || !isGitIgnoreFile(path) {
		return false
	}
	path = filepath.Clean(path)
	best := bestRoot(roots, path)
	if best == "" {
		return false
	}
	// Check the directory holding the rules file (not the rules file itself)
	// so a .gitignore that ignores itself still triggers cache reset.
	var dir string
	if filepath.Base(path) == ".gitignore" {
		dir = filepath.Dir(path)
	} else {
		// .git/info/exclude: check the directory containing .git, since
		// ".git" itself is typically in fixed Patterns.
		dir = filepath.Dir(filepath.Dir(filepath.Dir(path)))
	}
	if dir == best || !within(best, dir) {
		return true
	}
	return !ig.ignoreBelow(best, dir, true)
}

// rootOf is the directory of roots path is below, unless it is ignored,
// or below one ignored, or below none.
func (t *Tree) rootOf(roots []string, path string) (string, bool) {
	if path == "" {
		return "", false
	}
	path = filepath.Clean(path)
	best := bestRoot(roots, path)
	if best == "" {
		return "", false
	}
	return t.rootOfCleaned(best, path)
}

func (t *Tree) rootOfCleaned(best, path string) (string, bool) {
	if path == best || t.o.Ignore == nil {
		return best, true
	}
	if ig := t.ignoreRules(); ig != nil && !ig.usesGit() && !ig.hasExtra() {
		if ig.matchNoGitBelow(best, path) {
			return "", false
		}
		return best, true
	}
	// Each directory between the root and the path, as a recursive
	// Watcher would not have gone into an ignored one.
	var i int
	switch {
	case best == ".":
		i = 0
	case strings.HasSuffix(best, string(filepath.Separator)):
		i = len(best)
	default:
		i = len(best) + 1
	}
	for i < len(path) {
		sep := strings.IndexByte(path[i:], filepath.Separator)
		if sep < 0 {
			if t.ignoredBelow(best, path, isDir(path)) {
				return "", false
			}
			break
		}
		end := i + sep
		seg := path[:end]
		// Pass isDir=true for intermediate directories (including removed ones
		// per TreeOptions.Ignore), except when seg is an existing symlink so
		// git check-ignore does not reject "link/" with exit 128.
		if t.ignoredBelow(best, seg, !isSymlink(seg)) {
			return "", false
		}
		i = end + 1
	}
	return best, true
}

func (t *Tree) rootFor(path string) string {
	t.mu.Lock()
	roots := t.roots
	t.mu.Unlock()
	return bestRoot(roots, filepath.Clean(path))
}

func (t *Tree) ignoreRules() *Ignore {
	if ig, ok := t.o.Ignore.(*Ignore); ok && ig != nil {
		return ig
	}
	return nil
}

func (t *Tree) ignoredBelow(root, path string, isDir bool) bool {
	if t.o.Ignore == nil {
		return false
	}
	if ig := t.ignoreRules(); ig != nil {
		return ig.ignoreBelow(root, path, isDir)
	}
	return t.o.Ignore.Ignore(path, isDir)
}

// A treeSource is a source that follows a directory's tree only by
// watching each directory in it, as inotify does: watchTrees watches
// those below roots, but the ones its skip leaves out, and fails past
// maxDirs.
type treeSource interface {
	watchTrees(roots []string, maxDirs int) error
}

// A batchSkipper is an optional source capability (implemented by Linux
// inotify) that lets Tree batch git check-ignore queries across an entire
// BFS level of candidate directories instead of running git per parent.
type batchSkipper interface {
	setSkipBatch(fn func(dirs []string) []bool)
}
