package fswatch

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// Op is what happened to a path.
type Op uint8

const (
	// Create is a path that did not exist and now does.
	Create Op = iota + 1
	// Write is a file whose content, size or modification time changed,
	// including one replaced by another renamed over it, or deleted and
	// made again.
	Write
	// Remove is a path that existed and now does not.
	Remove
)

// String returns the operation's name, such as "write".
func (op Op) String() string {
	switch op {
	case Create:
		return "create"
	case Write:
		return "write"
	case Remove:
		return "remove"
	}
	return fmt.Sprintf("Op(%d)", uint8(op))
}

// Event is a change to one path.
type Event struct {
	// Path is the path as the watcher holds it: cleaned, below the path
	// given that it was found through.
	Path string
	// Op is what happened to it. A rename is a Remove of the old name and
	// a Create of the new one.
	Op Op
	// Dir reports whether the path is a directory, or for a Remove was
	// one.
	Dir bool
	// Same reports, for a Write, that [Options.Content] judged the file
	// the same as before: it was written, but nothing that matters
	// changed. Drop such events with [Options.Filter] if they are of no
	// interest.
	Same bool
}

// String returns the event as "write /path".
func (e Event) String() string {
	s := e.Op.String() + " " + e.Path
	if e.Same {
		s += " (same)"
	}
	return s
}

// Batch is the changes found close together, sorted by path, each path
// once.
type Batch struct {
	Changes []Event
	// At is when the first of them was found.
	At time.Time
}

// Paths returns the paths of b's changes.
func (b Batch) Paths() []string {
	out := make([]string, len(b.Changes))
	for i, e := range b.Changes {
		out[i] = e.Path
	}
	return out
}

// isStrictlySortedEvents reports whether es is strictly increasing by Path.
func isStrictlySortedEvents(es []Event) bool {
	for i := 1; i < len(es); i++ {
		if es[i-1].Path >= es[i].Path {
			return false
		}
	}
	return true
}

// merge adds o to b: a path in both takes the outcome of the two changes
// in turn.
func (b *Batch) merge(o Batch) {
	if len(o.Changes) == 0 {
		return
	}
	if b.At.IsZero() || !o.At.IsZero() && o.At.Before(b.At) {
		b.At = o.At
	}
	if isStrictlySortedEvents(b.Changes) && isStrictlySortedEvents(o.Changes) {
		if len(b.Changes) == 0 {
			b.Changes = slices.Clone(o.Changes)
			return
		}
		out := make([]Event, 0, len(b.Changes)+len(o.Changes))
		i, j := 0, 0
		for i < len(b.Changes) && j < len(o.Changes) {
			a, c := b.Changes[i], o.Changes[j]
			switch strings.Compare(a.Path, c.Path) {
			case -1:
				out = append(out, a)
				i++
			case 1:
				out = append(out, c)
				j++
			default:
				if m, keep := then(a, c); keep {
					out = append(out, m)
				}
				i++
				j++
			}
		}
		out = append(out, b.Changes[i:]...)
		out = append(out, o.Changes[j:]...)
		if len(out) == 0 {
			clear(b.Changes)
			b.Changes = nil
			b.At = time.Time{}
			return
		}
		b.Changes = out
		return
	}
	byPath := make(map[string]int, len(b.Changes))
	for i, e := range b.Changes {
		byPath[e.Path] = i
	}
	drop := map[int]bool{}
	for _, e := range o.Changes {
		i, ok := byPath[e.Path]
		if !ok || drop[i] {
			byPath[e.Path] = len(b.Changes)
			b.Changes = append(b.Changes, e)
			continue
		}
		if m, keep := then(b.Changes[i], e); keep {
			b.Changes[i] = m
		} else {
			drop[i] = true
		}
	}
	out := b.Changes[:0]
	for i, e := range b.Changes {
		if !drop[i] {
			out = append(out, e)
		}
	}
	clear(b.Changes[len(out):])
	b.Changes = out
	if len(b.Changes) == 0 {
		b.At = time.Time{}
		return
	}
	sortEvents(b.Changes)
}

// then returns what a followed by b amounts to, or false for nothing: a
// path made and removed again before anyone was told of it.
func then(a, b Event) (Event, bool) {
	switch {
	case a.Op == Create && b.Op == Remove:
		return Event{}, false
	case a.Op == Remove && b.Op != Remove:
		if b.Dir {
			b.Op, b.Same = Create, false
		} else {
			b.Op, b.Same = Write, false
		}
		return b, true
	case a.Op == Create:
		b.Op, b.Same = Create, false
		return b, true
	case b.Op == Remove:
		return b, true
	case b.Dir:
		b.Op, b.Same = Create, false
		return b, true
	}
	b.Op, b.Same = Write, a.Same && b.Same
	return b, true
}

func sortEvents(es []Event) {
	slices.SortStableFunc(es, func(a, b Event) int { return strings.Compare(a.Path, b.Path) })
}

// dedupEvents folds in sorted order what one path said twice into the
// event the pair amounts to: a remove repeated is one remove, a path
// made and removed again is nothing, and the rest is what then says.
func dedupEvents(evs []Event) []Event {
	dedup := evs[:0]
	for _, e := range evs {
		if n := len(dedup); n > 0 && dedup[n-1].Path == e.Path {
			if dedup[n-1].Op == Remove && e.Op == Remove {
				continue
			}
			if m, keep := then(dedup[n-1], e); keep {
				dedup[n-1] = m
			} else {
				dedup = dedup[:n-1]
			}
			continue
		}
		dedup = append(dedup, e)
	}
	clear(evs[len(dedup):])
	return dedup
}

// Content lets the caller judge what an edit to a file changed. It is
// asked only about the files Match picks, so that the watcher reads no
// others. Calls to Match and Sum are serialized by the watcher and do
// not need to be safe for concurrent use.
type Content struct {
	// Match reports whether the file at path is to be judged. Nil judges
	// none.
	Match func(path string) bool
	// Sum returns what of data, the file's content, matters: two versions
	// whose sums are equal are the same, and an edit from one to the other
	// is reported with [Event.Same] set. It may return string(data).
	Sum func(path string, data []byte) string
}

// The defaults of [Options].
const (
	// DefaultSettle is how long the watcher gathers what the system
	// reports before it scans: a program's save is several events a few
	// milliseconds apart.
	DefaultSettle = 15 * time.Millisecond
	// DefaultSteady is how long a file found empty or still changing is
	// looked at again before it is reported as it is.
	DefaultSteady = 50 * time.Millisecond
	// DefaultPoll is the time between scans without notifications.
	DefaultPoll = 250 * time.Millisecond
	// DefaultRescan is the time between scans with them.
	DefaultRescan = 2 * time.Second
)

// Options configure a [Watcher]. The zero value is ready to use.
type Options struct {
	// Recursive has a directory in the set stand for everything below
	// it, not only its entries. What Ignore ignores, and everything below
	// an ignored directory, is left out.
	Recursive bool
	// Ignore reports whether a path found in a directory of the set is
	// to be left out, with all below it. It is never asked about a path
	// given to [Watcher.Add] or [Watcher.Set], which is watched whatever
	// it says. [DefaultIgnore] and [NewIgnore] return an [Ignorer];
	// [IgnoreFunc] adapts a plain function. When an [*Ignore] with Git
	// enabled is given, the watcher resets it and rescans automatically
	// when a .gitignore changes. Nil leaves nothing out.
	Ignore Ignorer
	// Filter, when set, is asked about each event before it is reported;
	// false drops it.
	Filter func(Event) bool
	// Content, when its fields are set, judges edits to the files it
	// picks; see [Content].
	Content Content
	// Settle is how long the watcher gathers what the system reports
	// before it scans, so that the steps of one save are one scan and one
	// batch. Zero is [DefaultSettle]; a negative duration scans at once.
	Settle time.Duration
	// Steady is how long a file found empty, or changing while it is
	// looked at, is looked at again before it is reported as it is: a
	// save may be caught between truncating a file and writing it. Zero is
	// [DefaultSteady]; a negative duration reports at once.
	Steady time.Duration
	// Poll is the time between scans when there are no notifications.
	// Zero or negative is [DefaultPoll].
	Poll time.Duration
	// Rescan is the time between scans when there are, for a
	// notification that never came. Zero is [DefaultRescan]; a negative
	// duration disables periodic rescans while notifications are active.
	Rescan time.Duration
	// NoNotify polls instead of asking the operating system, for a file
	// system whose notifications cannot be trusted, such as a network
	// mount, and for tests.
	NoNotify bool
	// Logf, when set, is told what a person should know, such as the
	// watcher falling back to polling and why.
	Logf func(format string, args ...any)
	// Tracef, when set, is told each decision the watcher makes.
	Tracef func(format string, args ...any)
}

func (o *Options) defaults() {
	if o.Settle == 0 {
		o.Settle = DefaultSettle
	}
	if o.Steady == 0 {
		o.Steady = DefaultSteady
	}
	if o.Poll <= 0 {
		o.Poll = DefaultPoll
	}
	if o.Rescan == 0 {
		o.Rescan = DefaultRescan
	}
}

type syncReq struct {
	ctx   context.Context
	reply chan Batch
}

// Watcher watches a set of paths. A file in the set reports its own
// changes; a directory, the entries that are added to it, written or
// removed from it, and with [Options.Recursive], all below it. Its
// methods may be called from any goroutine.
type Watcher struct {
	o Options
	// newSource opens the system's source; tests replace it.
	newSource func(recursive bool, skip func(dir string) bool) (source, error)

	syncs       chan syncReq   // Sync's requests to Run
	rescans     chan struct{}  // Rescan's
	changed     chan struct{}  // the set changed shape: Add, Remove, Set
	run         sync.Mutex     // held while Run runs
	runMu       sync.Mutex     // guards state, stateCh, ready, readyClosed
	state       runState       // idle, busy (Sync / Run setup-teardown), or running
	stateCh     chan struct{}  // closed on any state transition out of non-idle
	ready       chan struct{}  // closed once Run has watches in place (or exits early)
	readyClosed bool           // whether ready has been closed for the current Run
	bgMu        sync.Mutex     // serializes bg.Add against bg.Wait
	bg          sync.WaitGroup // fingerprinting
	contentMu   sync.Mutex     // serializes Content.Match and Content.Sum
	reconcileMu sync.Mutex     // serializes Add/Remove/Set and scan reconcile; always acquired before mu

	mu     sync.Mutex
	roots  map[string]bool      // the paths given
	files  map[string]fileEntry // every path watched: the roots, and the entries found
	genSeq uint64               // monotonic registration generation for w.files
	// entries maps each directory whose entries are watched to them,
	// each with whether it is a directory (not a link to one), which a
	// recursive watch lists in turn.
	entries     map[string]map[string]bool
	sums        map[string]fileSum
	outbox      *Batch               // undelivered changes, preserved across Run exits and canceled Sync
	readErrs    map[string]string    // last ReadDir error logged per dir, to avoid spam
	racyDirs    map[string]time.Time // recently modified dirs to re-list once past coarse mtime tick
	pendingLogs []string             // log lines queued under w.mu, flushed after Unlock
	ignoreGen   uint64               // last observed generation of *Ignore
	ignoreSub   uint64               // active onReset subscription ID during Run
	shape       int                  // counts changes to roots and entries' keys
	peak        int                  // the most paths files held since its maps were made
	// scanned is check's slice of the paths and stamps it stats, kept
	// for the next check; only the one goroutine checking uses it.
	scanned []seenStamp
	// onFull, when set, is called as a full rescan starts; for tests.
	onFull func()
}

// fileSum is a file's Content sum and the stamp of the version it was
// taken of.
type fileSum struct {
	st  stamp
	sum string
}

// New returns a watcher of nothing yet; [Watcher.Add] gives it paths.
func New(opts Options) *Watcher {
	opts.defaults()
	w := &Watcher{
		o:         opts,
		newSource: newSource,
		syncs:     make(chan syncReq),
		changed:   make(chan struct{}, 1),
		rescans:   make(chan struct{}, 1),
		ready:     make(chan struct{}),
		roots:     map[string]bool{},
		files:     map[string]fileEntry{},
		entries:   map[string]map[string]bool{},
		sums:      map[string]fileSum{},
		readErrs:  map[string]string{},
		racyDirs:  map[string]time.Time{},
	}
	if ig := w.ignoreRules(); ig != nil {
		w.ignoreGen = ig.generation()
	}
	return w
}

func (w *Watcher) ignoreRules() *Ignore {
	if ig, ok := w.o.Ignore.(*Ignore); ok && ig != nil {
		return ig
	}
	return nil
}

func (w *Watcher) hasContent() bool {
	return w.o.Content.Match != nil && w.o.Content.Sum != nil
}

func (w *Watcher) contentMatches(path string) bool {
	if !w.hasContent() {
		return false
	}
	w.contentMu.Lock()
	defer w.contentMu.Unlock()
	return w.o.Content.Match(path)
}

func (w *Watcher) contentSum(path string, data []byte) string {
	w.contentMu.Lock()
	defer w.contentMu.Unlock()
	return w.o.Content.Sum(path, data)
}

func (w *Watcher) logf(format string, args ...any) {
	if w.o.Logf != nil {
		w.o.Logf(format, args...)
	}
}

func (w *Watcher) queueLogf(format string, args ...any) {
	if w.o.Logf != nil {
		w.pendingLogs = append(w.pendingLogs, fmt.Sprintf(format, args...))
	}
}

func (w *Watcher) flushLogs() {
	if w.o.Logf == nil {
		return
	}
	w.mu.Lock()
	logs := w.pendingLogs
	w.pendingLogs = nil
	w.mu.Unlock()
	for _, msg := range logs {
		w.o.Logf("%s", msg)
	}
}

func (w *Watcher) tracef(format string, args ...any) {
	if w.o.Tracef != nil {
		w.o.Tracef(format, args...)
	}
}

func (w *Watcher) ignored(path string, isDir bool) bool {
	return w.o.Ignore != nil && w.o.Ignore.Ignore(path, isDir)
}

func (w *Watcher) ignoredBelow(root, path string, isDir bool) bool {
	if w.o.Ignore == nil {
		return false
	}
	if ig := w.ignoreRules(); ig != nil {
		return ig.ignoreBelow(root, path, isDir)
	}
	return w.o.Ignore.Ignore(path, isDir)
}

// rootForLocked returns the deepest watched root containing path, or "".
// path must already be cleaned. w.mu is held.
func (w *Watcher) rootForLocked(path string) string {
	n := len(w.roots)
	if n == 0 || path == "" {
		return ""
	}
	if n == 1 {
		for r := range w.roots {
			if within(r, path) {
				return r
			}
		}
		return ""
	}
	if w.roots[path] {
		return path
	}
	volLen := len(filepath.VolumeName(path))
	for i := len(path) - 1; i >= 0; i-- {
		if path[i] != filepath.Separator {
			continue
		}
		if i == 0 {
			if cand := path[:1]; w.roots[cand] && within(cand, path) {
				return cand
			}
			break
		}
		if volLen > 0 && i == volLen {
			if cand := path[:i+1]; w.roots[cand] && within(cand, path) {
				return cand
			}
		}
		if cand := path[:i]; w.roots[cand] && within(cand, path) {
			return cand
		}
	}
	if w.roots["."] && within(".", path) {
		return "."
	}
	return ""
}

func (w *Watcher) rootFor(path string) string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.rootForLocked(filepath.Clean(path))
}

// Add watches paths as well. Empty strings are ignored. Each is stamped
// as it is now, a directory's entries with it, and is not reported for
// existing; a path that does not exist yet is reported when it appears.
func (w *Watcher) Add(paths ...string) {
	var stackClean [4]string
	clean := stackClean[:0]
	for _, p := range paths {
		if p != "" {
			clean = append(clean, filepath.Clean(p))
		}
	}
	if len(clean) == 0 {
		return
	}

	hasContent := w.hasContent()
	var stamped []pathGen
	w.reconcileMu.Lock()

	var stackNeed [4]string
	needStat := stackNeed[:0]
	w.mu.Lock()
	for _, p := range clean {
		if _, ok := w.files[p]; !ok {
			needStat = append(needStat, p)
		}
	}
	w.mu.Unlock()

	var stackSt [4]stamp
	statted := stackSt[:0]
	for _, p := range needStat {
		statted = append(statted, stat(p))
	}
	var statByPath map[string]stamp
	if len(needStat) > 4 {
		statByPath = make(map[string]stamp, len(needStat))
		for i, p := range needStat {
			statByPath[p] = statted[i]
		}
	}
	lookupStamp := func(p string) (stamp, bool) {
		if statByPath != nil {
			st, ok := statByPath[p]
			return st, ok
		}
		for i, np := range needStat {
			if np == p {
				return statted[i], true
			}
		}
		return stamp{}, false
	}

	needReconcile := false
	w.mu.Lock()
	for _, p := range clean {
		if !w.roots[p] {
			w.roots[p] = true
			w.shape++
		}
		fe, ok := w.files[p]
		if !ok {
			st, found := lookupStamp(p)
			if !found {
				st = stat(p)
			}
			gen := w.addFileLocked(p, st)
			if hasContent {
				stamped = append(stamped, pathGen{p, gen})
			}
			fe = fileEntry{st: st, gen: gen}
		}
		if fe.st.dir() {
			if _, listed := w.entries[p]; !listed {
				needReconcile = true
			}
		}
	}
	if !needReconcile {
		w.peak = max(w.peak, len(w.files))
	}
	w.mu.Unlock()

	if needReconcile {
		found, _ := w.reconcile()
		if hasContent {
			for _, f := range found {
				stamped = append(stamped, pathGen{f.path, f.gen})
			}
		}
	}
	w.reconcileMu.Unlock()
	w.flushLogs()
	if len(stamped) > 0 {
		w.fingerprint(stamped)
	}
	w.reshaped()
}

// Remove stops watching paths, and what was watched only for being
// found below them. Empty strings are ignored.
func (w *Watcher) Remove(paths ...string) {
	w.reconcileMu.Lock()
	w.mu.Lock()
	for _, p := range paths {
		if p == "" {
			continue
		}
		p = filepath.Clean(p)
		if w.roots[p] {
			delete(w.roots, p)
			w.shape++
		}
	}
	w.mu.Unlock()
	w.reconcile()
	w.reconcileMu.Unlock()
	w.flushLogs()
	w.reshaped()
}

// Set replaces the paths watched and returns those new to them, sorted.
// Empty strings are ignored. A path watched already, given or found,
// keeps the stamp it had, so a change made between two calls is still
// reported; a path new to the watcher is stamped as it is now.
func (w *Watcher) Set(paths []string) (added []string) {
	want := make(map[string]bool, len(paths))
	for _, p := range paths {
		if p != "" {
			want[filepath.Clean(p)] = true
		}
	}
	hasContent := w.hasContent()
	var stamped []pathGen
	w.reconcileMu.Lock()

	var needStat []string
	w.mu.Lock()
	for p := range want {
		if !w.roots[p] {
			if _, ok := w.files[p]; !ok {
				needStat = append(needStat, p)
			}
		}
	}
	w.mu.Unlock()

	var statByPath map[string]stamp
	if len(needStat) > 0 {
		statByPath = make(map[string]stamp, len(needStat))
		for _, p := range needStat {
			statByPath[p] = stat(p)
		}
	}

	needReconcile := false
	w.mu.Lock()
	for p := range w.roots {
		if !want[p] {
			delete(w.roots, p)
			w.shape++
			needReconcile = true
		}
	}
	for p := range want {
		if w.roots[p] {
			continue
		}
		w.roots[p] = true
		w.shape++
		added = append(added, p)
		fe, ok := w.files[p]
		if !ok {
			st, found := statByPath[p]
			if !found {
				st = stat(p)
			}
			gen := w.addFileLocked(p, st)
			if hasContent {
				stamped = append(stamped, pathGen{p, gen})
			}
			fe = fileEntry{st: st, gen: gen}
		} else if hasContent {
			stamped = append(stamped, pathGen{p, fe.gen})
		}
		if fe.st.dir() {
			if _, listed := w.entries[p]; !listed {
				needReconcile = true
			}
		}
	}
	if !needReconcile {
		w.peak = max(w.peak, len(w.files))
	}
	w.mu.Unlock()
	if needReconcile {
		found, _ := w.reconcile()
		if hasContent {
			for _, f := range found {
				stamped = append(stamped, pathGen{f.path, f.gen})
			}
		}
	}
	w.reconcileMu.Unlock()
	w.flushLogs()
	if len(stamped) > 0 {
		w.fingerprint(stamped)
	}
	w.reshaped()
	slices.Sort(added)
	return added
}

// Len returns the number of paths watched: those given, and those found
// in the directories among them.
func (w *Watcher) Len() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.files)
}

// reshaped tells Run that the directories to watch may have changed.
func (w *Watcher) reshaped() {
	select {
	case w.changed <- struct{}{}:
	default:
	}
}

// Rescan has Run list every directory in the set again and stat every
// path, as it does when the system says it lost events: for a change
// that nothing tells of, such as a file system mounted over a directory.
// It does not wait; asked twice before Run has rescanned, it rescans
// once.
func (w *Watcher) Rescan() {
	select {
	case w.rescans <- struct{}{}:
	default:
	}
}

type runState uint8

const (
	stateIdle runState = iota
	stateBusy
	stateRunning
)

func (w *Watcher) setState(st runState) {
	w.runMu.Lock()
	old := w.stateCh
	w.state = st
	if st == stateIdle {
		w.stateCh = nil
	} else {
		w.stateCh = make(chan struct{})
	}
	w.runMu.Unlock()
	if old != nil {
		close(old)
	}
}

// Ready returns a channel that is closed once [Watcher.Run] has
// installed its watches and is ready to report changes, or when Run
// returns early. Once Run has returned, Ready returns a new channel for
// the next Run.
func (w *Watcher) Ready() <-chan struct{} {
	w.runMu.Lock()
	defer w.runMu.Unlock()
	return w.ready
}

func (w *Watcher) markReady() {
	w.runMu.Lock()
	if !w.readyClosed {
		close(w.ready)
		w.readyClosed = true
	}
	w.runMu.Unlock()
}

func (w *Watcher) finishRun() {
	w.runMu.Lock()
	oldState := w.stateCh
	w.state = stateIdle
	w.stateCh = nil
	var unclosed chan struct{}
	if !w.readyClosed {
		unclosed = w.ready
	}
	w.ready = make(chan struct{})
	w.readyClosed = false
	w.runMu.Unlock()
	if unclosed != nil {
		close(unclosed)
	}
	if oldState != nil {
		close(oldState)
	}
}

func (w *Watcher) waitBG() {
	w.bgMu.Lock()
	w.bg.Wait()
	w.bgMu.Unlock()
}

// Sync scans now and returns what it found with whatever was waiting to
// be sent: what Run would send next. It is for the moment before acting
// on the files, to make sure nothing changed that a notification has not
// told of yet. While Run runs, Run does the scan; otherwise Sync scans
// itself. If ctx is done before the scan finishes, Sync returns ctx.Err()
// without discarding any pending batch.
func (w *Watcher) Sync(ctx context.Context) (Batch, error) {
	if err := ctx.Err(); err != nil {
		return Batch{}, err
	}
	for {
		w.runMu.Lock()
		switch w.state {
		case stateIdle:
			w.state = stateBusy
			w.stateCh = make(chan struct{})
			w.runMu.Unlock()
			return w.scanIdle(ctx)
		case stateBusy:
			ch := w.stateCh
			w.runMu.Unlock()
			if err := w.awaitBusy(ctx, ch); err != nil {
				return Batch{}, err
			}
		case stateRunning:
			ch := w.stateCh
			w.runMu.Unlock()
			b, retry, err := w.askRun(ctx, ch)
			if err != nil {
				return Batch{}, err
			}
			if retry {
				continue
			}
			return b, nil
		}
	}
}

// awaitBusy waits for the scan that holds the watcher to end, returning
// ctx.Err() if ctx ended first.
func (w *Watcher) awaitBusy(ctx context.Context, ch <-chan struct{}) error {
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// askRun asks a running Run for its next batch. It says to try again
// when the run ended before the ask was answered.
func (w *Watcher) askRun(ctx context.Context, ch <-chan struct{}) (Batch, bool, error) {
	req := syncReq{ctx: ctx, reply: make(chan Batch)}
	select {
	case w.syncs <- req:
	case <-ch:
		return Batch{}, true, nil
	case <-ctx.Done():
		return Batch{}, false, ctx.Err()
	}
	select {
	case b := <-req.reply:
		return b, false, nil
	case <-ch:
		return Batch{}, true, nil
	case <-ctx.Done():
		return Batch{}, false, ctx.Err()
	}
}

func (w *Watcher) mergeOutbox(b Batch) {
	if len(b.Changes) == 0 {
		return
	}
	w.mu.Lock()
	if w.outbox == nil {
		cp := b
		w.outbox = &cp
	} else {
		w.outbox.merge(b)
		if len(w.outbox.Changes) == 0 {
			w.outbox = nil
		}
	}
	w.mu.Unlock()
}

func (w *Watcher) peekOutbox() (Batch, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.outbox == nil || len(w.outbox.Changes) == 0 {
		return Batch{}, false
	}
	return *w.outbox, true
}

func (w *Watcher) takeOutbox() Batch {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.outbox == nil {
		return Batch{}
	}
	b := *w.outbox
	w.outbox = nil
	return b
}

func (w *Watcher) clearOutbox() {
	w.mu.Lock()
	w.outbox = nil
	w.mu.Unlock()
}

func (w *Watcher) scanIdle(ctx context.Context) (Batch, error) {
	defer w.setState(stateIdle)
	b, _, err := w.checkCtx(ctx, false, nil)
	if len(b.Changes) > 0 {
		w.mergeOutbox(b)
	}
	if err != nil {
		return Batch{}, err
	}
	return w.takeOutbox(), nil
}

// Run watches until ctx is done and sends each batch of changes on out.
// Changes found while nobody receives join the batch waiting to be sent.
// Run does not close out. It returns once every goroutine and system
// handle it started is gone. Only one Run may run at a time.
func (w *Watcher) Run(ctx context.Context, out chan<- Batch) {
	w.run.Lock()
	defer w.run.Unlock()
	w.claimRun()
	defer w.finishRun()
	defer w.waitBG()
	if ctx.Err() != nil {
		return
	}
	if ig := w.ignoreRules(); ig != nil {
		subID, unsub := ig.onReset(w.Rescan)
		w.mu.Lock()
		w.ignoreSub = subID
		w.mu.Unlock()
		defer func() {
			unsub()
			w.mu.Lock()
			w.ignoreSub = 0
			w.mu.Unlock()
		}()
	}
	l := w.startRun(ctx, out)
	defer l.stop()
	l.rewatch()
	if w.Len() > 0 {
		l.check(false, nil)
	} else {
		l.scanShape = l.watchShape
	}
	w.setState(stateRunning)
	w.markReady()
	defer w.setState(stateBusy)
	for {
		send, b := l.pending()
		wake := l.notices()
		select {
		case <-ctx.Done():
			return
		case send <- b:
			w.clearOutbox()
		case <-wake:
			l.woken()
		case <-l.settle:
			l.onSettle()
		case <-l.tickC():
			l.check(false, w.takeRacyDirs())
		case <-w.rescans:
			l.onRescan()
		case <-w.changed:
			l.onChanged()
		case req := <-w.syncs:
			l.serve(ctx, req)
		}
	}
}

// runLoop is the state of one Run: the watcher it serves, the system
// source it takes notices from (nil to poll), the shapes the watches and
// last scan were made for, the polling ticker, and the timer that lets
// changes landing close together settle before a scan.
type runLoop struct {
	w          *Watcher
	ctx        context.Context
	out        chan<- Batch
	src        source
	watchShape int
	scanShape  int
	tick       *time.Ticker
	settle     <-chan time.Time
	timer      *time.Timer
}

// startRun assembles a run loop: the system source, if there is one, and
// a ticker for polling or periodic rescans.
func (w *Watcher) startRun(ctx context.Context, out chan<- Batch) *runLoop {
	l := &runLoop{w: w, ctx: ctx, out: out, watchShape: -1, scanShape: -1}
	l.src = w.openSource()
	if l.src == nil {
		l.tick = time.NewTicker(w.o.Poll)
	} else if w.o.Rescan > 0 {
		l.tick = time.NewTicker(w.o.Rescan)
	}
	return l
}

// claimRun waits for any other Run to end and marks the watcher busy.
// w.run is held.
func (w *Watcher) claimRun() {
	for {
		w.runMu.Lock()
		if w.state == stateIdle {
			w.state = stateBusy
			w.stateCh = make(chan struct{})
			w.runMu.Unlock()
			return
		}
		ch := w.stateCh
		w.runMu.Unlock()
		<-ch
	}
}

// stop releases what the run holds: the settle timer, the system
// source, and the ticker.
func (l *runLoop) stop() {
	if l.timer != nil {
		l.timer.Stop()
	}
	if l.src != nil {
		l.src.close()
	}
	if l.tick != nil {
		l.tick.Stop()
	}
}

// tickC returns the ticker's channel, or nil when periodic rescans are
// disabled.
func (l *runLoop) tickC() <-chan time.Time {
	if l.tick == nil {
		return nil
	}
	return l.tick.C
}

// rewatch updates the system's watches after the set's shape changed,
// and reports whether it did: the shape is read under w.mu, together
// with the directories to watch.
func (l *runLoop) rewatch() bool {
	w := l.w
	w.mu.Lock()
	s := w.shape
	var entryDirs, parentDirs []string
	if s != l.watchShape && l.src != nil {
		entryDirs, parentDirs = w.dirs()
	}
	w.mu.Unlock()
	if s == l.watchShape {
		return false
	}
	l.watchShape = s
	if l.src != nil {
		var err error
		if pw, ok := l.src.(parentWatcher); ok {
			err = pw.watchWithParents(entryDirs, parentDirs)
		} else {
			dirs := make([]string, 0, len(entryDirs)+len(parentDirs))
			dirs = append(dirs, entryDirs...)
			dirs = append(dirs, parentDirs...)
			slices.Sort(dirs)
			err = l.src.watch(dirs)
		}
		if err != nil {
			l.fallBack(err)
		}
	}
	return true
}

// check scans and holds on to what changed, for the loop to send.
func (l *runLoop) check(full bool, relist map[string]bool) {
	watchedBefore := l.watchShape
	b, snapShape, err := l.w.checkCtx(l.ctx, full, relist)
	if len(b.Changes) > 0 {
		l.w.mergeOutbox(b)
	}
	if err == nil && snapShape == watchedBefore {
		l.scanShape = snapShape
	}
	l.rewatch()
}

// pending says what the loop may send: the batch found and not sent
// yet, or nothing, for a nil channel whose case is never ready.
func (l *runLoop) pending() (chan<- Batch, Batch) {
	if b, ok := l.w.peekOutbox(); ok {
		return l.out, b
	}
	return nil, Batch{}
}

// notices is the channel the system's notices arrive on, or nil while
// polling.
func (l *runLoop) notices() <-chan struct{} {
	if l.src == nil {
		return nil
	}
	return l.src.wake()
}

// woken arms the settle timer, if none runs: the system reported
// changes, which are given Settle to finish landing before a scan.
func (l *runLoop) woken() {
	if l.w.o.Settle < 0 {
		l.onSettle()
		return
	}
	if l.settle == nil {
		l.timer = time.NewTimer(l.w.o.Settle)
		l.settle = l.timer.C
	}
}

// onSettle takes what the system gathered in the settle time: a lost
// source or a lost notice means everything is scanned, otherwise only
// what is relevant.
func (l *runLoop) onSettle() {
	l.settle, l.timer = nil, nil
	if l.src == nil {
		return
	}
	paths, all, err := l.src.take()
	if err != nil {
		l.fallBack(err)
		l.check(true, nil)
		return
	}
	if all {
		l.w.tracef("the system lost events: rescanning everything")
		l.check(true, nil)
		return
	}
	scan, relist := l.w.relevant(paths)
	l.w.tracef("notified of %d paths: scan %v", len(paths), scan)
	if scan {
		l.check(false, relist)
	}
}

// onChanged rewatched after Add, Remove or Set changed the paths, and
// scans once, to close the window between Add and Set stamping paths and
// the new watches being live.
func (l *runLoop) onChanged() {
	rewatched := l.rewatch()
	if rewatched || l.scanShape != l.watchShape {
		l.check(false, nil)
	}
}

// onRescan scans everything on request: a change that nothing tells of,
// as when a file system is mounted over a directory.
func (l *runLoop) onRescan() {
	l.w.tracef("asked to rescan everything")
	l.check(true, nil)
}

// serve answers a Sync: it takes what the system has gathered, scans
// now, and hands the waiting batch to the asker. If the asker's context
// ends before receiving, the batch stays in outbox for Run to send.
func (l *runLoop) serve(runCtx context.Context, req syncReq) {
	if req.ctx.Err() != nil {
		return
	}
	if l.timer != nil {
		l.timer.Stop()
		l.settle, l.timer = nil, nil
	}
	var full bool
	var relist map[string]bool
	if l.src != nil {
		select {
		case <-l.src.wake():
		default:
		}
		paths, all, err := l.src.take()
		if err != nil {
			l.fallBack(err)
			full = true
		} else if all {
			l.w.tracef("the system lost events: rescanning everything")
			full = true
		} else if len(paths) > 0 {
			_, relist = l.w.relevant(paths)
		}
	}
	l.check(full, relist)
	b, _ := l.w.peekOutbox()
	select {
	case req.reply <- b:
		l.w.clearOutbox()
	case <-req.ctx.Done():
	case <-runCtx.Done():
	}
}

// openSource returns the system's source watching the set's directories,
// or nil to poll, saying why when it matters.
func (w *Watcher) openSource() source {
	if w.o.NoNotify {
		w.tracef("polling every %s, as asked", w.o.Poll)
		return nil
	}
	src, err := w.newSource(w.o.Recursive, func(dir string) bool {
		return w.ignoredBelow(w.rootFor(dir), dir, true)
	})
	if err != nil {
		w.logf("%v; looking for changes every %s instead", err, w.o.Poll)
		return nil
	}
	return src
}

// fallBack gives up on src after err, for polling.
func (l *runLoop) fallBack(err error) {
	l.w.logf("%v; looking for changes every %s instead", err, l.w.o.Poll)
	l.src.close()
	l.src = nil
	if l.tick == nil {
		l.tick = time.NewTicker(l.w.o.Poll)
	} else {
		l.tick.Reset(l.w.o.Poll)
	}
}

// dirs returns the directories whose entries are watched and the parent
// directories of roots not already among them (watched only for a root
// appearing or disappearing). Both slices are sorted and disjoint. w.mu is held.
func (w *Watcher) dirs() (entryDirs, parentDirs []string) {
	entryDirs = make([]string, 0, len(w.entries))
	for d := range w.entries {
		entryDirs = append(entryDirs, d)
	}
	slices.Sort(entryDirs)

	parents := make(map[string]bool, len(w.roots))
	for r := range w.roots {
		p := filepath.Dir(r)
		if _, listed := w.entries[p]; !listed {
			parents[p] = true
		}
	}
	if len(parents) > 0 {
		parentDirs = make([]string, 0, len(parents))
		for p := range parents {
			parentDirs = append(parentDirs, p)
		}
		slices.Sort(parentDirs)
	}
	return entryDirs, parentDirs
}

// relevant reports whether paths, as a source reported them, are worth a
// scan, and which directories are to be listed again: one is watched, or
// is not ignored and is in a directory whose entries are.
func (w *Watcher) relevant(paths []string) (scan bool, relist map[string]bool) {
	addRelist := func(d string) {
		if relist == nil {
			relist = map[string]bool{}
		}
		relist[d] = true
	}
	type candidate struct {
		path string
		root string
	}
	var maybe []candidate
	noIgnore := w.o.Ignore == nil
	w.mu.Lock()
	for _, p := range paths {
		p = filepath.Clean(p)
		if _, ok := w.files[p]; ok {
			scan = true
			if _, listed := w.entries[p]; listed {
				addRelist(p)
			}
			continue
		}
		parent := filepath.Dir(p)
		if _, listed := w.entries[parent]; listed {
			if noIgnore {
				scan = true
				addRelist(parent)
			} else {
				maybe = append(maybe, candidate{path: p, root: w.rootForLocked(p)})
			}
		}
	}
	w.mu.Unlock()
	if len(maybe) == 0 {
		return scan, relist
	}
	ig := w.ignoreRules()
	noGitIgnore := ig != nil && !ig.usesGit()
	for _, c := range maybe {
		var ignored bool
		if noGitIgnore {
			ignored = ig.matchNoGitBelow(c.root, c.path)
		} else {
			ignored = w.ignoredBelow(c.root, c.path, isDir(c.path))
		}
		if !ignored {
			scan = true
			addRelist(filepath.Dir(c.path))
		}
	}
	return scan, relist
}

// short names up to three paths, for a trace.
func short(paths []string) string {
	if len(paths) <= 3 {
		return strings.Join(paths, ", ")
	}
	return strings.Join(paths[:3], ", ") + ", ..."
}
