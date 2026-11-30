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

var errNotRegular = errors.New("fswatch: not a regular file")

const (
	stampExist uint8 = 1 << iota
	stampDir
	stampRegular
)

// stamp is what a scan compares: a path that differs in any of these has
// changed. Pointer-free (24 bytes on 64-bit) so large file maps avoid
// per-entry time.Location pointer slots.
type stamp struct {
	modSec  int64
	size    int64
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
func readRegular(f *os.File, size int64) ([]byte, error) {
	const maxHint = 16 << 20
	capHint := 512
	if size > 0 {
		if size >= maxHint {
			capHint = maxHint + 1
		} else {
			capHint = int(size) + 1
		}
	}
	b := make([]byte, 0, capHint)
	for {
		n, err := f.Read(b[len(b):cap(b)])
		b = b[:len(b)+n]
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
	if ig := w.ignoreRules(); ig != nil && ig.usesGit() {
		return ig.scanDirsGit([]dirRoot{{dir: dir, root: root}})[0]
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
	if len(dirs) == 0 {
		return nil
	}
	if ig := w.ignoreRules(); ig != nil && ig.usesGit() {
		return ig.scanDirsGit(dirs)
	}
	listings := make([]dirListing, len(dirs))
	for i, dr := range dirs {
		listings[i] = w.scanDir(dr.root, dr.dir)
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
const racyDirWindow = 50 * time.Millisecond

// applyDirListing records the outcome of scanDir(dir). On a non-ENOENT
// ReadDir error (such as transient EACCES), any existing w.entries[dir] is
// preserved so watched children are not falsely reported as removed.
// w.mu is held.
func (w *Watcher) applyDirListing(dir string, res dirListing) {
	if res.err != nil {
		msg := res.err.Error()
		if w.readErrs[dir] != msg {
			w.readErrs[dir] = msg
			w.queueLogf("reading %s: %v", dir, res.err)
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
	if fe, ok := w.files[dir]; ok && fe.st.dir() {
		now := time.Now()
		if age := now.Sub(fe.st.modTime()); age > -racyDirWindow && age < racyDirWindow {
			w.racyDirs[dir] = now.Add(racyDirWindow)
		}
	}
}

// takeRacyDirs pops directories whose racyDirWindow has elapsed so a
// periodic poll/rescan re-lists them once more.
func (w *Watcher) takeRacyDirs() map[string]bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.racyDirs) == 0 {
		return nil
	}
	now := time.Now()
	var due map[string]bool
	for dir, after := range w.racyDirs {
		if !now.Before(after) {
			if due == nil {
				due = map[string]bool{}
			}
			due[dir] = true
			delete(w.racyDirs, dir)
		}
	}
	return due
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
	w.mu.Lock()
	frontier := w.missingDirsLocked()
	w.mu.Unlock()

	for len(frontier) > 0 {
		listings := w.scanDirs(frontier)

		w.mu.Lock()
		var next []dirRoot
		var seenNext map[string]bool
		for i, m := range frontier {
			if _, ok := w.entries[m.dir]; !ok {
				w.applyDirListing(m.dir, listings[i])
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
		statted[i] = stat(p)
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
		ds = w.relistDirs(toRelist, ds, reshape)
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
			ds = w.relistDirs(allDirs, ds, true)
		}
		w.reconcileMu.Unlock()
		w.flushLogs()
	}

	b := Batch{Changes: w.judgeCtx(ctx, ds), At: at}
	if w.o.Tracef != nil && len(b.Changes) > 0 {
		w.tracef("scan: %d changed (%s)", len(b.Changes), short(b.Paths()))
	}
	if err := ctx.Err(); err != nil {
		return b, snapShape, err
	}
	return b, snapShape, nil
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
		if s := stat(e.path); s != e.st {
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

// relistDirs lists the named directories again outside w.mu, reconciles
// the set with what is on disk now when any directory listing changed or
// reshape is true, and appends what appeared or went.
// w.reconcileMu is held; w.mu must NOT be held.
func (w *Watcher) relistDirs(relist map[string]bool, ds []delta, reshape bool) []delta {
	needReconcile := reshape
	if len(relist) > 0 {
		w.mu.Lock()
		dirs := make([]dirRoot, 0, len(relist))
		for d := range relist {
			if _, listed := w.entries[d]; listed {
				dirs = append(dirs, dirRoot{dir: d, root: w.rootForLocked(d)})
			}
		}
		w.mu.Unlock()

		listings := w.scanDirs(dirs)

		w.mu.Lock()
		for i, dr := range dirs {
			oldEnts, listed := w.entries[dr.dir]
			if !listed {
				continue
			}
			if !needReconcile && (listings[i].err != nil || !entriesEqual(oldEnts, listings[i].entries)) {
				needReconcile = true
			}
			w.applyDirListing(dr.dir, listings[i])
		}
		w.mu.Unlock()
	}
	if !needReconcile {
		return ds
	}
	added, dropped := w.reconcile()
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
	for i := range looks {
		if ev, ok := w.settled(&looks[i]); ok {
			evs = append(evs, ev)
		}
	}
	sortEvents(evs)
	return w.filtered(dedupEvents(evs))
}

// eventsOf says what each delta became: an event for a path made,
// written, or removed, a removal or directory transition also dropping
// the sum held of it, and, for a file written, a look, to be watched
// until it holds still.
func (w *Watcher) eventsOf(ds []delta) (evs []Event, looks []look) {
	for _, d := range ds {
		ev, ok := d.event()
		if !ok {
			continue
		}
		if ev.Op == Remove || ev.Dir {
			w.mu.Lock()
			delete(w.sums, d.path)
			w.mu.Unlock()
			evs = append(evs, ev)
			continue
		}
		content := d.new.regular() && w.contentMatches(d.path)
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
		data, err := readFile(l.d.path)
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
	w.bg.Add(1)
	w.bgMu.Unlock()
	go func() {
		defer w.bg.Done()
		for _, t := range files {
			before := stat(t.path)
			if !before.exist() || !before.regular() {
				continue
			}
			src, err := readFile(t.path)
			if err != nil || stat(t.path) != before {
				continue
			}
			sum := w.contentSum(t.path, src)
			w.mu.Lock()
			fe, watched := w.files[t.path]
			if _, ok := w.sums[t.path]; watched && fe.gen == t.gen && !ok {
				w.sums[t.path] = fileSum{before, sum}
			}
			w.mu.Unlock()
		}
	}()
}
