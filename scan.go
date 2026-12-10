package fswatch

import (
	"context"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"time"
)

var (
	errNotRegular = errors.New("fswatch: not a regular file")
	errTooLarge   = errors.New("fswatch: file exceeds Content.MaxSize")
)

const (
	stampExist uint8 = 1 << iota
	stampDir
	stampRegular
)

// stamp is what a scan compares: a path that differs in any of these has
// changed. Pointer-free (32 bytes on 64-bit) so large file maps avoid
// per-entry time.Location pointer slots. ino is the file's inode number on
// Unix (0 elsewhere), so a file atomically replaced by another renamed over
// it with the same size and modification time, as cp -p, rsync -t or a tar
// restore leave it, is still seen to have changed; a chmod keeps it.
type stamp struct {
	modSec  int64
	size    int64
	ino     uint64
	modNsec int32
	flags   uint8
}

func (s stamp) exist() bool        { return s.flags&stampExist != 0 }
func (s stamp) dir() bool          { return s.flags&stampDir != 0 }
func (s stamp) regular() bool      { return s.flags&stampRegular != 0 }
func (s stamp) modTime() time.Time { return time.Unix(s.modSec, int64(s.modNsec)) }

// fileEntry is a watched path's last observed stamp and registration
// generation. gen changes whenever a path is removed and re-added, so an
// in-flight scan or fingerprint cannot overwrite a newer registration.
type fileEntry struct {
	st  stamp
	gen uint64
}

type pathGen struct {
	path string
	gen  uint64
}

// readRegular reads f to EOF, pre-sizing the buffer from the fstat size
// hint while capping the initial allocation against bogus or huge sizes.
// When maxSize > 0 and the file exceeds maxSize bytes, it returns errTooLarge.
func readRegular(f *os.File, size, maxSize int64) ([]byte, error) {
	if maxSize > 0 && size > maxSize {
		return nil, errTooLarge
	}
	const maxHint = 16 << 20
	capHint := 512
	if size > 0 {
		hint := size
		if maxSize > 0 && hint > maxSize {
			hint = maxSize
		}
		if hint >= maxHint {
			capHint = maxHint + 1
		} else {
			capHint = int(hint) + 1
		}
	}
	b := make([]byte, 0, capHint)
	for {
		if maxSize > 0 {
			rem := maxSize - int64(len(b))
			if int64(cap(b)-len(b)) > rem+1 {
				// Bound single read to at most rem+1 bytes so we detect
				// overflow without allocating past maxSize.
				end := len(b) + int(rem) + 1
				n, err := f.Read(b[len(b):end])
				b = b[:len(b)+n]
				if int64(len(b)) > maxSize {
					return nil, errTooLarge
				}
				if err != nil {
					if err == io.EOF {
						err = nil
					}
					return b, err
				}
				continue
			}
		}
		n, err := f.Read(b[len(b):cap(b)])
		b = b[:len(b)+n]
		if maxSize > 0 && int64(len(b)) > maxSize {
			return nil, errTooLarge
		}
		if err != nil {
			if err == io.EOF {
				err = nil
			}
			return b, err
		}
		if len(b) == cap(b) {
			b = append(b, 0)[:len(b)]
		}
	}
}

// delta is a path whose stamp changed.
type delta struct {
	path     string
	old, new stamp
	gen      uint64
}

// dirRoot pairs a directory to scan with the deepest watched root containing it.
type dirRoot struct {
	dir  string
	root string
}

// dirListing is the outcome of reading and filtering a directory outside w.mu.
type dirListing struct {
	entries map[string]bool
	err     error
}

// scanDir reads dir's entries and filters out ignored paths below root.
// w.mu must NOT be held so Ignore callbacks (which may call Watcher.Len)
// never deadlock and slow disk or git calls do not stall other operations.
func (w *Watcher) scanDir(root, dir string) dirListing {
	return w.scanDirCtx(context.Background(), root, dir)
}

func (w *Watcher) scanDirCtx(ctx context.Context, root, dir string) dirListing {
	if ctx.Err() != nil {
		return dirListing{}
	}
	if ig := w.ignoreRules(); ig != nil && ig.usesGit() {
		return ig.scanDirsGitCtx(ctx, []dirRoot{{dir: dir, root: root}})[0]
	}
	des, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return dirListing{}
		}
		return dirListing{err: err}
	}
	if len(des) == 0 {
		return dirListing{}
	}
	if ig := w.ignoreRules(); ig != nil {
		return dirListing{entries: ig.scanDirNoGit(root, dir, des)}
	}
	if w.o.Ignore == nil {
		out := make(map[string]bool, len(des))
		for _, de := range des {
			out[filepath.Join(dir, de.Name())] = de.IsDir()
		}
		return dirListing{entries: out}
	}
	var out map[string]bool
	for _, de := range des {
		p := filepath.Join(dir, de.Name())
		d := de.IsDir()
		if w.ignored(p, d) {
			continue
		}
		if out == nil {
			out = map[string]bool{}
		}
		out[p] = d
	}
	return dirListing{entries: out}
}

// scanDirs reads and filters dirs outside w.mu, batching git check-ignore
// across all directories when *Ignore with Git enabled is in use.
func (w *Watcher) scanDirs(dirs []dirRoot) []dirListing {
	return w.scanDirsCtx(context.Background(), dirs)
}

func (w *Watcher) scanDirsCtx(ctx context.Context, dirs []dirRoot) []dirListing {
	if len(dirs) == 0 || ctx.Err() != nil {
		return nil
	}
	if ig := w.ignoreRules(); ig != nil && ig.usesGit() {
		return ig.scanDirsGitCtx(ctx, dirs)
	}
	listings := make([]dirListing, len(dirs))
	for i, dr := range dirs {
		if ctx.Err() != nil {
			break
		}
		listings[i] = w.scanDirCtx(ctx, dr.root, dr.dir)
	}
	return listings
}

func entriesEqual(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}

// racyDirWindow is how recent a directory's mtime must be when listed to
// schedule one follow-up re-list on a later poll/rescan tick, catching
// entries created within the same coarse filesystem timestamp tick (such as
// Windows' ~15.6ms timer granularity).
const (
	racyDirWindow      = 50 * time.Millisecond
	readErrInitBackoff = 500 * time.Millisecond
	readErrMaxBackoff  = 30 * time.Second
)

type readErrState struct {
	msg       string
	nextRetry time.Time
	backoff   time.Duration
}

// applyDirListing records the outcome of scanDir(dir). On a non-ENOENT
// ReadDir error (such as transient EACCES), any existing w.entries[dir] is
// preserved so watched children are not falsely reported as removed, and a
// backed-off retry is scheduled. dirStamp is the pre-ReadDir stamp when dir
// is not yet registered in w.files. w.mu is held.
func (w *Watcher) applyDirListing(dir string, res dirListing, dirStamp stamp) {
	now := time.Now()
	if res.err != nil {
		msg := res.err.Error()
		prev := w.readErrs[dir]
		if prev.msg != msg {
			w.queueLogf("reading %s: %v", dir, res.err)
		}
		backoff := prev.backoff * 2
		if backoff < readErrInitBackoff {
			backoff = readErrInitBackoff
		}
		if backoff > readErrMaxBackoff {
			backoff = readErrMaxBackoff
		}
		w.readErrs[dir] = readErrState{
			msg:       msg,
			nextRetry: now.Add(backoff),
			backoff:   backoff,
		}
		if _, existed := w.entries[dir]; !existed {
			w.entries[dir] = nil
			w.shape++
		}
		return
	}
	delete(w.readErrs, dir)
	if _, existed := w.entries[dir]; !existed {
		w.shape++
	}
	w.entries[dir] = res.entries
	st := dirStamp
	if fe, ok := w.files[dir]; ok && fe.st.dir() {
		st = fe.st
	}
	if st.dir() {
		if age := now.Sub(st.modTime()); age > -racyDirWindow && age < racyDirWindow {
			w.racyDirs[dir] = now.Add(racyDirWindow)
		}
	}
}

// takeDueDirs pops directories whose racyDirWindow has elapsed and collects
// directories whose ReadDir error retry backoff has elapsed.
func (w *Watcher) takeDueDirs() map[string]bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.racyDirs) == 0 && len(w.readErrs) == 0 {
		return nil
	}
	now := time.Now()
	var due map[string]bool
	add := func(dir string) {
		if due == nil {
			due = map[string]bool{}
		}
		due[dir] = true
	}
	for dir, after := range w.racyDirs {
		if !now.Before(after) {
			add(dir)
			delete(w.racyDirs, dir)
		}
	}
	for dir, st := range w.readErrs {
		if !st.nextRetry.IsZero() && !now.Before(st.nextRetry) {
			add(dir)
			// Advance nextRetry so a single scan doesn't spin if dir isn't listed.
			st.nextRetry = now.Add(st.backoff)
			w.readErrs[dir] = st
		}
	}
	return due
}

// nextDueDir returns the earliest scheduled retry time among racyDirs and readErrs.
func (w *Watcher) nextDueDir() (time.Time, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	var earliest time.Time
	var ok bool
	for _, t := range w.racyDirs {
		if !ok || t.Before(earliest) {
			earliest = t
			ok = true
		}
	}
	for _, st := range w.readErrs {
		if !st.nextRetry.IsZero() && (!ok || st.nextRetry.Before(earliest)) {
			earliest = st.nextRetry
			ok = true
		}
	}
	return earliest, ok
}

// addFileLocked registers a path in w.files with a fresh generation. w.mu is held.
func (w *Watcher) addFileLocked(p string, st stamp) uint64 {
	w.genSeq++
	w.files[p] = fileEntry{st: st, gen: w.genSeq}
	return w.genSeq
}

// missingDirsLocked returns reachable directories that are not yet in
// w.entries, each paired with the deepest watched root containing it.
// w.mu is held.
func (w *Watcher) missingDirsLocked() []dirRoot {
	reach := make(map[string]bool, len(w.entries))
	var missing []dirRoot
	var visit func(dir string)
	visit = func(dir string) {
		if reach[dir] {
			return
		}
		reach[dir] = true
		ents, ok := w.entries[dir]
		if !ok {
			missing = append(missing, dirRoot{dir: dir, root: w.rootForLocked(dir)})
			return
		}
		if !w.o.Recursive {
			return
		}
		for e, sub := range ents {
			if sub {
				visit(e)
			}
		}
	}
	for r := range w.roots {
		if w.files[r].st.dir() {
			visit(r)
		}
	}
	return missing
}

// collectReconcileLocked walks reachable directories, returning the reachable
// directory set and any entry paths not yet present in w.files. Every reachable
// directory must already be present in w.entries. w.mu is held.
func (w *Watcher) collectReconcileLocked() (reach map[string]bool, needStat []string) {
	reach = make(map[string]bool, len(w.entries))
	var visit func(dir string)
	visit = func(dir string) {
		if reach[dir] {
			return
		}
		reach[dir] = true
		ents := w.entries[dir]
		for e, sub := range ents {
			if _, ok := w.files[e]; !ok {
				needStat = append(needStat, e)
			}
			if w.o.Recursive && sub {
				visit(e)
			}
		}
	}
	for r := range w.roots {
		if w.files[r].st.dir() {
			visit(r)
		}
	}
	return reach, needStat
}

// finishReconcileLocked registers statted new entries, prunes unreachable
// directories and files, and compacts maps. w.mu is held.
func (w *Watcher) finishReconcileLocked(reach map[string]bool, needStat []string, statted []stamp) (added []seenStamp, dropped map[string]stamp) {
	if len(needStat) > 0 {
		added = make([]seenStamp, 0, len(needStat))
		for i, e := range needStat {
			if _, ok := w.files[e]; ok {
				continue
			}
			ents := w.entries[filepath.Dir(e)]
			if ents == nil {
				continue
			}
			if _, ok := ents[e]; !ok {
				continue
			}
			st := statted[i]
			gen := w.addFileLocked(e, st)
			added = append(added, seenStamp{path: e, st: st, gen: gen})
		}
	}
	for d := range w.entries {
		if !reach[d] {
			delete(w.entries, d)
			delete(w.readErrs, d)
			delete(w.racyDirs, d)
			w.shape++
		}
	}
	for p, fe := range w.files {
		if w.roots[p] {
			continue
		}
		if ents := w.entries[filepath.Dir(p)]; ents != nil {
			if _, ok := ents[p]; ok {
				continue
			}
		}
		if dropped == nil {
			dropped = map[string]stamp{}
		}
		dropped[p] = fe.st
		delete(w.files, p)
		delete(w.sums, p)
	}
	w.compact()
	return added, dropped
}

// reconcile brings the paths watched in line with the roots and the
// entries of the directories among them: a directory newly to be listed
// is read outside w.mu, and its entries stamped outside w.mu; what
// nothing leads to any more is dropped. It returns the paths that came,
// and those that went with their last stamps. w.reconcileMu is held;
// w.mu must NOT be held.
func (w *Watcher) reconcile() (added []seenStamp, dropped map[string]stamp) {
	return w.reconcileCtx(context.Background())
}

func (w *Watcher) reconcileCtx(ctx context.Context) (added []seenStamp, dropped map[string]stamp) {
	w.mu.Lock()
	frontier := w.missingDirsLocked()
	w.mu.Unlock()

	var dirStamps map[string]stamp
	for len(frontier) > 0 {
		if ctx.Err() != nil {
			return nil, nil
		}
		// Stat each frontier directory BEFORE ReadDir so any entry created
		// between ReadDir and registration moves the directory's mtime past
		// its recorded stamp instead of being silently swallowed.
		preStamps := make([]stamp, len(frontier))
		for i, m := range frontier {
			preStamps[i] = stat(m.dir)
		}
		listings := w.scanDirsCtx(ctx, frontier)
		if ctx.Err() != nil {
			return nil, nil
		}
		if dirStamps == nil {
			dirStamps = make(map[string]stamp, len(frontier))
		}
		for i, m := range frontier {
			if _, ok := dirStamps[m.dir]; !ok {
				dirStamps[m.dir] = preStamps[i]
			}
		}

		w.mu.Lock()
		var next []dirRoot
		var seenNext map[string]bool
		for i, m := range frontier {
			if _, ok := w.entries[m.dir]; !ok {
				w.applyDirListing(m.dir, listings[i], preStamps[i])
			}
			if w.o.Recursive {
				for e, sub := range w.entries[m.dir] {
					if !sub {
						continue
					}
					if _, listed := w.entries[e]; listed {
						continue
					}
					if seenNext == nil {
						seenNext = map[string]bool{}
					}
					if seenNext[e] {
						continue
					}
					seenNext[e] = true
					next = append(next, dirRoot{dir: e, root: w.rootForLocked(e)})
				}
			}
		}
		w.mu.Unlock()
		frontier = next
	}

	if ctx.Err() != nil {
		return nil, nil
	}
	w.mu.Lock()
	reach, needStat := w.collectReconcileLocked()
	if len(needStat) == 0 {
		added, dropped = w.finishReconcileLocked(reach, nil, nil)
		w.mu.Unlock()
		return added, dropped
	}
	w.mu.Unlock()

	statted := make([]stamp, len(needStat))
	for i, p := range needStat {
		if i&63 == 0 && ctx.Err() != nil {
			return nil, nil
		}
		if st, ok := dirStamps[p]; ok {
			statted[i] = st
		} else {
			statted[i] = stat(p)
		}
	}

	w.mu.Lock()
	added, dropped = w.finishReconcileLocked(reach, needStat, statted)
	w.mu.Unlock()
	return added, dropped
}

// seenStamp is a path, its stamp, and its registration generation as a scan saw it.
type seenStamp struct {
	path string
	st   stamp
	gen  uint64
}

// compactBelow is the fewest paths a watcher must once have held before
// its maps are made again for having shrunk.
const compactBelow = 4096

// compact makes the maps again, at the size of what they hold, once the
// set has shrunk to a quarter of the most it held: a map never gives
// back the room it grew to, and a large tree watched once and then
// dropped kept hundreds of megabytes of it. w.mu is held.
func (w *Watcher) compact() {
	n := len(w.files)
	w.peak = max(w.peak, n)
	if w.peak < compactBelow || n > w.peak/4 {
		return
	}
	w.roots = remake(w.roots)
	w.files = remake(w.files)
	w.entries = remake(w.entries)
	w.sums = remake(w.sums)
	w.readErrs = remake(w.readErrs)
	w.racyDirs = remake(w.racyDirs)
	w.scanned = nil
	w.peak = n
}

// remake returns a copy of m, sized to what it holds.
func remake[K comparable, V any](m map[K]V) map[K]V {
	out := make(map[K]V, len(m))
	maps.Copy(out, m)
	return out
}

// check scans and returns what changed. full lists every directory
// again; relist names those to list again besides the ones whose stamps
// changed.
func (w *Watcher) check(full bool, relist map[string]bool) Batch {
	b, _, _ := w.checkCtx(context.Background(), full, relist)
	return b
}

// checkCtx is check, aborting before any state is updated if ctx is done
// during statting, and stopping steady waits promptly if ctx is done later.
// When canceled during steady, any already-absorbed batch is still returned
// alongside ctx.Err() so callers can retain it in w.outbox.
func (w *Watcher) checkCtx(ctx context.Context, full bool, relist map[string]bool) (Batch, int, error) {
	if err := ctx.Err(); err != nil {
		return Batch{}, 0, err
	}
	at := time.Now()
	seen, snapShape, onFull := w.snapshot()
	if full && onFull != nil {
		onFull()
	}

	// Stat outside the lock, so Add and Set are never held up by a slow
	// disk, keeping only the paths that changed.
	defer func() {
		clear(seen) // hold no paths the set may drop
		w.mu.Lock()
		if cap(seen) <= 2*len(w.files)+64 {
			w.scanned = seen[:0]
		}
		w.mu.Unlock()
	}()
	changed, err := w.changes(ctx, seen)
	if err != nil {
		return Batch{}, 0, err
	}

	if err := ctx.Err(); err != nil {
		return Batch{}, 0, err
	}
	w.reconcileMu.Lock()
	w.mu.Lock()
	if ig := w.ignoreRules(); ig != nil {
		if g := ig.generation(); g != w.ignoreGen {
			w.ignoreGen = g
			full = true
		}
	}
	ds, toRelist, reshape := w.absorbLocked(changed, full, relist)
	subID := w.ignoreSub
	w.mu.Unlock()
	if reshape || len(toRelist) > 0 {
		ds = w.relistDirsCtx(ctx, toRelist, ds, reshape)
	}
	w.reconcileMu.Unlock()
	w.flushLogs()

	if ig := w.ignoreRules(); ig != nil && ig.usesGit() && hasGitIgnoreChange(ds) {
		ig.resetFrom(subID)
		w.reconcileMu.Lock()
		w.mu.Lock()
		w.ignoreGen = ig.generation()
		allDirs := make(map[string]bool, len(w.entries))
		for d := range w.entries {
			allDirs[d] = true
		}
		w.mu.Unlock()
		if len(allDirs) > 0 {
			ds = w.relistDirsCtx(ctx, allDirs, ds, true)
		}
		w.reconcileMu.Unlock()
		w.flushLogs()
	}

	b := Batch{Changes: w.judgeCtx(ctx, ds), At: at}
	dur := time.Since(at)
	w.mu.Lock()
	w.lastScan = dur
	w.mu.Unlock()
	if w.o.Tracef != nil && len(b.Changes) > 0 {
		w.tracef("scan: %d changed (%s)", len(b.Changes), short(b.Paths()))
	}
	if err := ctx.Err(); err != nil {
		return b, snapShape, err
	}
	return b, snapShape, nil
}

// checkHintsCtx performs a targeted O(k) scan of only hintPaths and relist
// directories for large trees when notifications are active and a periodic
// safety sweep is enabled. Returns needFull=true if ignore rules changed and
// a full scan is required instead.
func (w *Watcher) checkHintsCtx(ctx context.Context, hints []string, relist map[string]bool) (b Batch, needFull bool, err error) {
	if err := ctx.Err(); err != nil {
		return Batch{}, false, err
	}
	at := time.Now()
	seen := make([]seenStamp, 0, len(hints))
	w.mu.Lock()
	if ig := w.ignoreRules(); ig != nil && ig.generation() != w.ignoreGen {
		w.mu.Unlock()
		return Batch{}, true, nil
	}
	for _, p := range hints {
		if fe, ok := w.files[p]; ok {
			seen = append(seen, seenStamp{path: p, st: fe.st, gen: fe.gen})
		}
	}
	w.mu.Unlock()

	changed, err := w.changes(ctx, seen)
	if err != nil {
		return Batch{}, false, err
	}
	if err := ctx.Err(); err != nil {
		return Batch{}, false, err
	}

	w.reconcileMu.Lock()
	w.mu.Lock()
	if ig := w.ignoreRules(); ig != nil && ig.generation() != w.ignoreGen {
		w.mu.Unlock()
		w.reconcileMu.Unlock()
		return Batch{}, true, nil
	}
	ds, toRelist, reshape := w.absorbLocked(changed, false, relist)
	subID := w.ignoreSub
	w.mu.Unlock()
	if reshape || len(toRelist) > 0 {
		ds = w.relistDirsCtx(ctx, toRelist, ds, reshape)
	}
	w.reconcileMu.Unlock()
	w.flushLogs()

	if ig := w.ignoreRules(); ig != nil && ig.usesGit() && hasGitIgnoreChange(ds) {
		ig.resetFrom(subID)
		w.reconcileMu.Lock()
		w.mu.Lock()
		w.ignoreGen = ig.generation()
		allDirs := make(map[string]bool, len(w.entries))
		for d := range w.entries {
			allDirs[d] = true
		}
		w.mu.Unlock()
		if len(allDirs) > 0 {
			ds = w.relistDirsCtx(ctx, allDirs, ds, true)
		}
		w.reconcileMu.Unlock()
		w.flushLogs()
	}

	b = Batch{Changes: w.judgeCtx(ctx, ds), At: at}
	dur := time.Since(at)
	w.mu.Lock()
	w.lastScan = dur
	w.mu.Unlock()
	if w.o.Tracef != nil && len(b.Changes) > 0 {
		w.tracef("hint scan: %d changed (%s)", len(b.Changes), short(b.Paths()))
	}
	if err := ctx.Err(); err != nil {
		return b, false, err
	}
	return b, false, nil
}

func hasGitIgnoreChange(ds []delta) bool {
	for _, d := range ds {
		if isGitIgnoreFile(d.path) {
			return true
		}
	}
	return false
}

// snapshot takes the paths and stamps of the last scan into a slice
// kept from scan to scan: a watch of a large tree stats every path each
// scan, and a map or a slice made afresh for each was garbage of
// hundreds of megabytes every few seconds. It also takes w.shape and
// onFull, and returns with w.mu unlocked.
func (w *Watcher) snapshot() (seen []seenStamp, shape int, onFull func()) {
	w.mu.Lock()
	seen = w.scanned[:0]
	w.scanned = nil
	if cap(seen) > 2*len(w.files)+64 {
		seen = nil // the set shrank: let the larger go
	}
	if cap(seen) < len(w.files) {
		seen = make([]seenStamp, 0, len(w.files))
	}
	for p, fe := range w.files {
		seen = append(seen, seenStamp{path: p, st: fe.st, gen: fe.gen})
	}
	shape = w.shape
	onFull = w.onFull
	w.mu.Unlock()
	return seen, shape, onFull
}

// changes stats the paths of the last scan and keeps those whose stamp
// is no longer what the scan saw.
func (w *Watcher) changes(ctx context.Context, seen []seenStamp) ([]seenStamp, error) {
	changed := seen[:0]
	for i, e := range seen {
		if i&63 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if s, ok := statResult(e.path); ok && s != e.st {
			changed = append(changed, seenStamp{path: e.path, st: s, gen: e.gen})
		}
	}
	return changed, nil
}

// absorbLocked folds what the stat found into the set, while w.mu is held:
// each changed path's delta of old to new, its new stamp, and the
// directories to list again. w.mu is held.
func (w *Watcher) absorbLocked(changed []seenStamp, full bool, relist map[string]bool) (ds []delta, toRelist map[string]bool, reshape bool) {
	toRelist = relist
	addRelist := func(d string) {
		if toRelist == nil {
			toRelist = map[string]bool{}
		}
		toRelist[d] = true
	}
	reshape = full
	for _, e := range changed {
		p, s := e.path, e.st
		fe, ok := w.files[p]
		if !ok || fe.gen != e.gen || fe.st == s {
			continue // unchanged, or dropped/re-added while this scan ran
		}
		old := fe.st
		ds = append(ds, delta{path: p, old: old, new: s, gen: fe.gen})
		w.files[p] = fileEntry{st: s, gen: fe.gen}
		if old.dir() != s.dir() || !s.exist() {
			if parent := filepath.Dir(p); parent != p {
				if _, listed := w.entries[parent]; listed {
					addRelist(parent)
				}
			}
		}
		if old.dir() != s.dir() {
			reshape = true
		} else if w.roots[p] && old.exist() != s.exist() {
			// A missing file root appeared (or vanished); trigger rewatch so
			// its parent directory gets an OS watch if it was missing before.
			w.shape++
		}
		if s.dir() {
			if _, listed := w.entries[p]; listed {
				addRelist(p)
			}
		}
	}
	if full {
		for d := range w.entries {
			addRelist(d)
		}
	}
	return ds, toRelist, reshape
}

// relistDirs lists the named directories again outside w.mu. When reshape is
// false and only non-directory entries changed, it applies the diff
// incrementally in O(|changed dir entries|) instead of running a full-tree
// reconcile under w.mu.
// w.reconcileMu is held; w.mu must NOT be held.
func (w *Watcher) relistDirs(relist map[string]bool, ds []delta, reshape bool) []delta {
	return w.relistDirsCtx(context.Background(), relist, ds, reshape)
}

func (w *Watcher) relistDirsCtx(ctx context.Context, relist map[string]bool, ds []delta, reshape bool) []delta {
	needFullReconcile := reshape
	var incAdded []string
	var incRemoved []string
	if len(relist) > 0 {
		if ctx.Err() != nil {
			return ds
		}
		w.mu.Lock()
		dirs := make([]dirRoot, 0, len(relist))
		for d := range relist {
			if _, listed := w.entries[d]; listed {
				dirs = append(dirs, dirRoot{dir: d, root: w.rootForLocked(d)})
			}
		}
		w.mu.Unlock()

		listings := w.scanDirsCtx(ctx, dirs)
		if ctx.Err() != nil {
			return ds
		}

		w.mu.Lock()
		for i, dr := range dirs {
			oldEnts, listed := w.entries[dr.dir]
			if !listed {
				continue
			}
			res := listings[i]
			if res.err != nil {
				w.applyDirListing(dr.dir, res, stamp{})
				continue
			}
			if !needFullReconcile && !entriesEqual(oldEnts, res.entries) {
				// Check whether only non-directory entries changed.
				dirChanged := false
				var dirAdded, dirRemoved []string
				for p, sub := range res.entries {
					oldSub, existed := oldEnts[p]
					if !existed {
						if sub {
							dirChanged = true
							break
						}
						if _, tracked := w.files[p]; !tracked {
							dirAdded = append(dirAdded, p)
						}
					} else if oldSub != sub {
						dirChanged = true
						break
					}
				}
				if !dirChanged {
					for p, oldSub := range oldEnts {
						if _, still := res.entries[p]; !still {
							if oldSub {
								dirChanged = true
								break
							}
							dirRemoved = append(dirRemoved, p)
						}
					}
				}
				if dirChanged {
					needFullReconcile = true
				} else {
					incAdded = append(incAdded, dirAdded...)
					incRemoved = append(incRemoved, dirRemoved...)
				}
			}
			w.applyDirListing(dr.dir, res, stamp{})
		}
		w.mu.Unlock()
	}
	if !needFullReconcile {
		if len(incAdded) == 0 && len(incRemoved) == 0 {
			return ds
		}
		var statted []stamp
		if len(incAdded) > 0 {
			statted = make([]stamp, len(incAdded))
			for i, p := range incAdded {
				statted[i] = stat(p)
			}
		}
		var added []seenStamp
		var dropped map[string]stamp
		w.mu.Lock()
		for i, p := range incAdded {
			if _, ok := w.files[p]; ok {
				continue
			}
			ents := w.entries[filepath.Dir(p)]
			if ents == nil {
				continue
			}
			if _, ok := ents[p]; !ok {
				continue
			}
			st := statted[i]
			gen := w.addFileLocked(p, st)
			added = append(added, seenStamp{path: p, st: st, gen: gen})
		}
		for _, p := range incRemoved {
			if w.roots[p] {
				continue
			}
			if ents := w.entries[filepath.Dir(p)]; ents != nil {
				if _, ok := ents[p]; ok {
					continue
				}
			}
			fe, ok := w.files[p]
			if !ok {
				continue
			}
			if dropped == nil {
				dropped = map[string]stamp{}
			}
			dropped[p] = fe.st
			delete(w.files, p)
			delete(w.sums, p)
		}
		w.compact()
		w.mu.Unlock()
		for _, a := range added {
			if a.st.exist() {
				ds = append(ds, delta{path: a.path, old: stamp{}, new: a.st, gen: a.gen})
			}
		}
		return w.dropDeltas(ds, dropped)
	}
	added, dropped := w.reconcileCtx(ctx)
	for _, a := range added {
		if a.st.exist() {
			ds = append(ds, delta{path: a.path, old: stamp{}, new: a.st, gen: a.gen})
		}
	}
	return w.dropDeltas(ds, dropped)
}

// dropDeltas appends a delta for each dropped path that existed, and
// empties the new stamp of a delta that already said the path changed,
// so that the two amount to a removal.
func (w *Watcher) dropDeltas(ds []delta, dropped map[string]stamp) []delta {
	if len(dropped) == 0 {
		return ds
	}
	var byPath map[string]int
	if len(ds) > 0 {
		byPath = make(map[string]int, len(ds))
		for i, d := range ds {
			byPath[d.path] = i
		}
	}
	for p, st := range dropped {
		if !st.exist() {
			continue
		}
		if i, ok := byPath[p]; ok {
			ds[i].new = stamp{}
		} else {
			ds = append(ds, delta{path: p, old: st, new: stamp{}})
		}
	}
	return ds
}

// foldDeltas collapses duplicate deltas for the same path in chronological
// order into a single net transition (first.old -> last.new) before
// eventsOf splits immediate events from looks.
func foldDeltas(ds []delta) []delta {
	if len(ds) <= 1 {
		return ds
	}
	byPath := make(map[string]int, len(ds))
	out := ds[:0]
	for _, d := range ds {
		if i, ok := byPath[d.path]; ok {
			out[i].new = d.new
			out[i].gen = d.gen
		} else {
			byPath[d.path] = len(out)
			out = append(out, d)
		}
	}
	clear(ds[len(out):])
	return out
}

// look is a file being judged: one created or written, which is looked
// at until it holds still.
type look struct {
	ev      Event
	d       delta
	content bool   // Content judges it
	prev    stamp  // as last seen
	data    []byte // non-nil only while a steady empty file awaits Steady expiry
	sum     string
	hasSum  bool // Content.Sum was computed for a steady version
	done    bool
	steady  bool // it held still
}

// steadyStep is the time between looks at a file that does not hold
// still.
const steadyStep = 5 * time.Millisecond

// judge turns what a scan found into events. A file created or written
// is looked at until it holds still, for up to Options.Steady across all
// of them, and its content judged when Options.Content picks it.
func (w *Watcher) judge(ds []delta) []Event {
	return w.judgeCtx(context.Background(), ds)
}

func (w *Watcher) judgeCtx(ctx context.Context, ds []delta) []Event {
	ds = foldDeltas(ds)
	evs, looks := w.eventsOf(ds)
	w.steady(ctx, looks)
	canceled := ctx.Err() != nil
	for i := range looks {
		if canceled && !looks[i].done {
			w.rollbackLook(&looks[i])
			continue
		}
		if ev, ok := w.settled(&looks[i]); ok {
			evs = append(evs, ev)
		}
	}
	sortEvents(evs)
	return w.filtered(dedupEvents(evs))
}

// rollbackLook restores w.files[l.d.path] to its pre-scan stamp when steady
// is interrupted by context cancellation before the file settled, preserving
// w.sums so the next scan can judge Content and emptiness accurately.
func (w *Watcher) rollbackLook(l *look) {
	w.mu.Lock()
	if fe, watched := w.files[l.d.path]; watched && fe.gen == l.d.gen {
		w.files[l.d.path] = fileEntry{st: l.d.old, gen: fe.gen}
	}
	w.mu.Unlock()
}

// eventsOf says what each delta became: an event for a path made,
// written, or removed, a removal or directory transition also dropping
// the sum held of it, and, for a file written, a look, to be watched
// until it holds still.
func (w *Watcher) eventsOf(ds []delta) (evs []Event, looks []look) {
	hasContent := w.hasContent()
	for _, d := range ds {
		ev, ok := d.event()
		if !ok {
			continue
		}
		if ev.Op == Remove || ev.Dir {
			if hasContent {
				w.mu.Lock()
				delete(w.sums, d.path)
				w.mu.Unlock()
			}
			evs = append(evs, ev)
			continue
		}
		content := hasContent && d.new.regular() && w.contentMatches(d.path)
		looks = append(looks, look{ev: ev, d: d, content: content, prev: d.new})
	}
	return evs, looks
}

// event says what became of the path from old to new, or that there is
// nothing to tell: a path made and removed again undoes itself, and a
// directory whose entries changed is told of by them.
func (d delta) event() (Event, bool) {
	ev := Event{Path: d.path}
	switch {
	case !d.old.exist() && !d.new.exist():
		return Event{}, false
	case !d.old.exist() && d.new.exist():
		ev.Op, ev.Dir = Create, d.new.dir()
	case d.old.exist() && !d.new.exist():
		ev.Op, ev.Dir = Remove, d.old.dir()
	case d.old.dir() && d.new.dir():
		return Event{}, false // a directory's entries changed, which they say
	case d.new.dir():
		ev.Op, ev.Dir = Create, true // file replaced by a directory
	case d.old.dir():
		ev.Op, ev.Dir = Create, false // directory replaced by a file
	default:
		ev.Op, ev.Dir = Write, false
	}
	return ev, true
}

// filtered keeps the events the caller's Filter accepts.
func (w *Watcher) filtered(evs []Event) []Event {
	if w.o.Filter == nil {
		return evs
	}
	kept := evs[:0]
	for _, e := range evs {
		if w.o.Filter(e) {
			kept = append(kept, e)
		}
	}
	clear(evs[len(kept):])
	return kept
}

// steady looks at each file until it holds still: not empty, and the
// same twice running, or, for one whose content is judged, the same
// before and after it was read. A file is looked at for the first time at
// once, and compared with what the scan saw, so one that is written and
// left costs one more stat.
//
// An empty file is taken as one caught being written, though it held
// still: a save truncates a file and then writes it, and a scan and a
// look can both fall in between. One that stays empty is reported as it
// is when the time is up.
func (w *Watcher) steady(ctx context.Context, looks []look) {
	if len(looks) == 0 {
		return
	}
	deadline := time.Now().Add(w.o.Steady)
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	// First pass across all looks; collect only the indices still pending
	// so retry ticks never re-scan already settled looks.
	var active []int
	for i := range looks {
		if ctx.Err() != nil {
			return
		}
		w.lookOnce(&looks[i])
		if !looks[i].done {
			active = append(active, i)
		}
	}
	for len(active) > 0 {
		if w.o.Steady < 0 || time.Now().After(deadline) {
			return
		}
		if timer == nil {
			timer = time.NewTimer(steadyStep)
		} else {
			timer.Reset(steadyStep)
		}
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		next := active[:0]
		for _, idx := range active {
			if ctx.Err() != nil {
				return
			}
			w.lookOnce(&looks[idx])
			if !looks[idx].done {
				next = append(next, idx)
			}
		}
		active = next
	}
}

// lookOnce looks at a file once more: one whose content is judged is
// read whole between two stats and summed as soon as it stabilizes, one
// that is not is only statted, and either is done when it has gone or
// held still.
func (w *Watcher) lookOnce(l *look) {
	if l.content {
		before := stat(l.d.path)
		if !before.exist() || !before.regular() {
			l.prev = before
			l.data = nil
			l.done = true
			return
		}
		maxSize := w.o.Content.MaxSize
		if maxSize > 0 && before.size > maxSize {
			l.prev = before
			l.data = nil
			l.done = true
			return
		}
		data, err := readFile(l.d.path, maxSize)
		after := stat(l.d.path)
		l.prev = after
		switch {
		case !after.exist() || !after.regular():
			l.data = nil
			l.done = true
		case err == nil && before == after && len(data) > 0:
			l.sum = w.contentSum(l.d.path, data)
			l.hasSum = true
			l.data = nil
			l.done, l.steady = true, true
		case err == nil && before == after && len(data) == 0:
			if data == nil {
				data = []byte{}
			}
			l.data = data
		case err != nil && !transient(err) && !os.IsNotExist(err):
			l.data = nil
			l.done = true // unreadable: reported as found
		default:
			l.data = nil
		}
		return
	}
	cur := stat(l.d.path)
	switch {
	case !cur.exist() || cur.dir() != l.d.new.dir():
		l.done = true
	case cur == l.prev && (cur.size > 0 || !cur.regular()):
		l.done, l.steady = true, true
	}
	l.prev = cur
}

// settled makes the event of a file that was looked at, and keeps its
// stamp as the one the next scan compares with, so that it is not judged
// again for what this look already saw.
func (w *Watcher) settled(l *look) (Event, bool) {
	ev, p, st := l.ev, l.d.path, l.prev
	if l.content && !l.hasSum && st.exist() && st.regular() && l.data != nil {
		l.sum = w.contentSum(p, l.data)
		l.hasSum = true
		l.data = nil
	}
	w.mu.Lock()
	fe, watched := w.files[p]
	sameReg := watched && fe.gen == l.d.gen
	if !sameReg {
		w.mu.Unlock()
		if !st.exist() {
			if ev.Op == Create {
				return Event{}, false
			}
			ev.Op = Remove
		}
		return ev, true
	}
	if !st.exist() {
		// Gone while it was looked at.
		delete(w.sums, p)
		if w.roots[p] {
			w.files[p] = fileEntry{st: st, gen: fe.gen}
		} else {
			delete(w.files, p)
			if ents := w.entries[filepath.Dir(p)]; ents != nil {
				delete(ents, p)
			}
		}
		w.mu.Unlock()
		if ev.Op == Create {
			return Event{}, false
		}
		ev.Op = Remove
		return ev, true
	}
	if st.dir() != l.d.new.dir() {
		// File turned into a directory during steady: leave w.files[p] at
		// its pre-dir stamp and trigger a rescan so reconcile updates parent
		// entries and discovers children.
		delete(w.sums, p)
		w.mu.Unlock()
		w.Rescan()
		return ev, true
	}
	w.files[p] = fileEntry{st: st, gen: fe.gen}
	if !l.content {
		w.mu.Unlock()
		return ev, true
	}
	if !l.hasSum {
		delete(w.sums, p)
		w.mu.Unlock()
		return ev, true
	}
	old, ok := w.sums[p]
	w.sums[p] = fileSum{st, l.sum}
	w.mu.Unlock()
	ev.Same = ev.Op == Write && ok && old.st == l.d.old && old.sum == l.sum
	return ev, true
}

// fingerprint takes, meanwhile, the Content sums a later edit of targets
// is compared with, each with the stamp of the version read, or none for
// a file that changed while it was read.
func (w *Watcher) fingerprint(targets []pathGen) {
	if !w.hasContent() || len(targets) == 0 {
		return
	}
	var files []pathGen
	for _, t := range targets {
		if w.contentMatches(t.path) {
			files = append(files, t)
		}
	}
	if len(files) == 0 {
		return
	}
	w.bgMu.Lock()
	if w.bgStop == nil {
		w.bgStop = make(chan struct{})
	}
	stop := w.bgStop
	w.bgActive++
	w.bgMu.Unlock()
	maxSize := w.o.Content.MaxSize
	go func() {
		defer func() {
			w.bgMu.Lock()
			w.bgActive--
			if w.bgActive == 0 {
				w.bgCond.Broadcast()
			}
			w.bgMu.Unlock()
		}()
		for _, t := range files {
			select {
			case <-stop:
				return
			default:
			}
			w.mu.Lock()
			fe, watched := w.files[t.path]
			_, hasSum := w.sums[t.path]
			w.mu.Unlock()
			if !watched || fe.gen != t.gen || hasSum {
				continue
			}
			before := stat(t.path)
			if !before.exist() || !before.regular() || (maxSize > 0 && before.size > maxSize) {
				continue
			}
			src, err := readFile(t.path, maxSize)
			if err != nil || stat(t.path) != before {
				continue
			}
			select {
			case <-stop:
				return
			default:
			}
			sum := w.contentSum(t.path, src)
			w.mu.Lock()
			fe, watched = w.files[t.path]
			if _, ok := w.sums[t.path]; watched && fe.gen == t.gen && !ok {
				w.sums[t.path] = fileSum{before, sum}
			}
			w.mu.Unlock()
		}
	}()
}
