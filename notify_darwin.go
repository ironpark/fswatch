package fswatch

import (
	"bytes"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"unsafe"

	"github.com/ebitengine/purego"
)

var (
	_ source           = (*fsevents)(nil)
	_ parentWatcher    = (*fsevents)(nil)
	_ treeRootSource   = (*fsevents)(nil)
	_ pathFilterSetter = (*fsevents)(nil)
)

// On macOS the source is FSEvents, called through purego so that a
// program using the package still builds without cgo. A stream watches
// the few roots that hold the watched directories, recursively, and names
// each file that changed; kqueue, the alternative, needs a descriptor for
// each file.
//
// FSEvents calls back on a thread of its dispatch queue, which Go has
// never seen. purego's callback enters Go there as cgo's would: with cgo
// through runtime/cgo, and without it through purego's fakecgo, which
// supplies the same hooks. The callback copies the paths, queues them and
// returns; it never blocks.

const (
	cfStringEncodingUTF8 = 0x08000100
	eventIDSinceNow      = ^uint64(0)

	// FSEventStreamCreateFlags
	createNoDefer    = 0x02 // the first event after a quiet spell comes at once
	createWatchRoot  = 0x04 // say when a root, or a directory above it, moves
	createFileEvents = 0x10 // name the file, not just its directory

	// FSEventStreamEventFlags that mean events were lost or coalesced
	// into a directory, that a root moved, or that a volume was mounted
	// or unmounted below one: anything below may have changed.
	eventMustScanSubDirs = 0x01
	eventUserDropped     = 0x02
	eventKernelDropped   = 0x04
	eventRootChanged     = 0x20
	eventMount           = 0x40
	eventUnmount         = 0x80
	eventRescan          = eventMustScanSubDirs | eventUserDropped | eventKernelDropped |
		eventRootChanged | eventMount | eventUnmount

	// latency is how long FSEvents gathers events before calling back,
	// after the first, which NoDefer delivers at once.
	latency = 0.01
)

// fsContext is FSEventStreamContext. info carries the stream's key in
// streams; the stream copies the struct and calls no retain or release.
type fsContext struct {
	_    int // version, 0
	info uintptr
	_    [3]uintptr // retain, release, copyDescription: none
}

var fse struct {
	once sync.Once
	err  error

	create         func(alloc, callback uintptr, ctx *fsContext, paths uintptr, since uint64, latency float64, flags uint32) uintptr
	setQueue       func(stream, queue uintptr)
	start          func(stream uintptr) bool
	stop           func(stream uintptr)
	invalidate     func(stream uintptr)
	release        func(stream uintptr)
	cfString       func(alloc uintptr, s string, encoding uint32) uintptr
	cfArray        func(alloc uintptr, values *uintptr, n int, callbacks uintptr) uintptr
	cfRelease      func(cf uintptr)
	arrayCallbacks uintptr // &kCFTypeArrayCallBacks

	queue    uintptr // the serial dispatch queue every stream calls back on
	callback uintptr

	mu      sync.Mutex
	streams map[uintptr]*fsevents
	next    uintptr
}

func loadFSEvents() error {
	fse.once.Do(func() {
		cs, err := purego.Dlopen("/System/Library/Frameworks/CoreServices.framework/CoreServices", purego.RTLD_NOW|purego.RTLD_GLOBAL)
		if err != nil {
			fse.err = err
			return
		}
		cf, err := purego.Dlopen("/System/Library/Frameworks/CoreFoundation.framework/CoreFoundation", purego.RTLD_NOW|purego.RTLD_GLOBAL)
		if err != nil {
			fse.err = err
			return
		}
		sys, err := purego.Dlopen("/usr/lib/libSystem.B.dylib", purego.RTLD_NOW|purego.RTLD_GLOBAL)
		if err != nil {
			fse.err = err
			return
		}
		// RegisterLibFunc panics on a missing symbol; check first.
		for _, s := range []struct {
			lib  uintptr
			name string
		}{
			{cs, "FSEventStreamCreate"}, {cs, "FSEventStreamSetDispatchQueue"}, {cs, "FSEventStreamStart"},
			{cs, "FSEventStreamStop"}, {cs, "FSEventStreamInvalidate"}, {cs, "FSEventStreamRelease"},
			{cf, "CFStringCreateWithCString"}, {cf, "CFArrayCreate"}, {cf, "CFRelease"},
			{cf, "kCFTypeArrayCallBacks"}, {sys, "dispatch_queue_create"},
		} {
			if _, err := purego.Dlsym(s.lib, s.name); err != nil {
				fse.err = err
				return
			}
		}
		purego.RegisterLibFunc(&fse.create, cs, "FSEventStreamCreate")
		purego.RegisterLibFunc(&fse.setQueue, cs, "FSEventStreamSetDispatchQueue")
		purego.RegisterLibFunc(&fse.start, cs, "FSEventStreamStart")
		purego.RegisterLibFunc(&fse.stop, cs, "FSEventStreamStop")
		purego.RegisterLibFunc(&fse.invalidate, cs, "FSEventStreamInvalidate")
		purego.RegisterLibFunc(&fse.release, cs, "FSEventStreamRelease")
		purego.RegisterLibFunc(&fse.cfString, cf, "CFStringCreateWithCString")
		purego.RegisterLibFunc(&fse.cfArray, cf, "CFArrayCreate")
		purego.RegisterLibFunc(&fse.cfRelease, cf, "CFRelease")
		fse.arrayCallbacks, _ = purego.Dlsym(cf, "kCFTypeArrayCallBacks")
		var queueCreate func(label string, attr uintptr) uintptr
		purego.RegisterLibFunc(&queueCreate, sys, "dispatch_queue_create")
		// A serial queue (attr NULL): callbacks never overlap.
		fse.queue = queueCreate("fswatch", 0)
		if fse.queue == 0 {
			fse.err = fmt.Errorf("dispatch_queue_create failed")
			return
		}
		// One callback for every stream: purego never frees one.
		fse.callback = purego.NewCallback(fsCallback)
		fse.streams = map[uintptr]*fsevents{}
	})
	return fse.err
}

// fsCallback is FSEventStreamCallback, on the dispatch queue's thread.
func fsCallback(_ uintptr, info uintptr, n uintptr, paths, flags, _ unsafe.Pointer) {
	fse.mu.Lock()
	s := fse.streams[info]
	fse.mu.Unlock()
	if s == nil || n == 0 {
		return
	}
	ps := unsafe.Slice((**byte)(paths), n)
	fl := unsafe.Slice((*uint32)(flags), n)

	s.rmu.Lock()
	real := s.real
	directOnly := s.directOnly
	s.rmu.Unlock()
	var filter func(string) bool
	if fp := s.filter.Load(); fp != nil {
		filter = *fp
	}

	var matched []string
	signaled := false
	s.queue.mu.Lock()
	for i, p := range ps {
		if fl[i]&eventRootChanged != 0 {
			s.needRecreate.Store(true)
		}
		if fl[i]&eventRescan != 0 {
			s.queue.all = true
			s.queue.allFlag.Store(true)
			signaled = true
			continue
		}
		if s.queue.all {
			continue
		}
		path := cString(p)
		matched = appendGivenFiltered(matched[:0], real, directOnly, path)
		for _, g := range matched {
			if filter != nil && filter(g) {
				continue
			}
			s.queue.pushLocked(g)
			signaled = true
		}
	}
	s.queue.mu.Unlock()
	if signaled {
		s.queue.signal()
	}
}

// cString copies a NUL-terminated C string.
func cString(p *byte) string {
	if p == nil {
		return ""
	}
	n := 0
	for *(*byte)(unsafe.Add(unsafe.Pointer(p), n)) != 0 {
		n++
	}
	return string(unsafe.Slice(p, n))
}

// fsevents is a source on one FSEvents stream, replaced when the roots
// change.
type fsevents struct {
	queue
	key          uintptr
	recursive    bool
	needRecreate atomic.Bool
	// filter, when set, drops paths in the callback before they are
	// queued; see pathFilterSetter.
	filter atomic.Pointer[func(string) bool]

	mu          sync.Mutex // held while the stream is replaced
	stream      uintptr
	roots       []string
	lastDirs    []string
	lastParents []string

	// The callback reads real under its own lock, never under mu: a
	// stream may wait for its callback to return while it stops.
	rmu sync.Mutex
	// real maps a root as FSEvents names it, with symbolic links and
	// filesystem case resolved (/private/var for /var), to the root as given.
	real [][2]string
	// directOnly marks entries of real (parallel slice) that only accept
	// events on the directory itself or its direct children, preventing
	// unrelated sibling subtrees under parent-only roots from waking the watcher.
	directOnly []bool
}

func newSource(recursive bool, _ func(string) bool) (source, error) {
	if err := loadFSEvents(); err != nil {
		return nil, fmt.Errorf("FSEvents: %w", err)
	}
	s := &fsevents{queue: newQueue(), recursive: recursive}
	fse.mu.Lock()
	fse.next++
	s.key = fse.next
	fse.streams[s.key] = s
	fse.mu.Unlock()
	return s, nil
}

func (s *fsevents) setPathFilter(fn func(string) bool) {
	if fn == nil {
		s.filter.Store(nil)
		return
	}
	s.filter.Store(&fn)
}

func (s *fsevents) watchesSubtrees() bool             { return s.recursive }
func (s *fsevents) watchesExistingRootDeletion() bool { return true }

// take returns queued notifications, recreating the FSEvents stream if a
// prior eventRootChanged invalidated s.real (such as a retargeted symlink
// or replaced root).
func (s *fsevents) take() ([]string, bool, error) {
	paths, all, err := s.queue.take()
	if s.needRecreate.Swap(false) {
		s.mu.Lock()
		dirs := slices.Clone(s.lastDirs)
		parents := slices.Clone(s.lastParents)
		hasStream := s.stream != 0
		s.mu.Unlock()
		if hasStream {
			if rerr := s.watchDirs(dirs, parents, true); rerr != nil && err == nil {
				err = rerr
			}
		}
	}
	return paths, all, err
}

// given rewrites path, as FSEvents reports it, to every matching root as
// given. When no root matches, it returns path unchanged.
func (s *fsevents) given(path string) []string {
	s.rmu.Lock()
	real := s.real
	s.rmu.Unlock()
	return appendGiven(nil, real, path)
}

func appendGiven(out []string, real [][2]string, path string) []string {
	for _, r := range real {
		if within(r[0], path) {
			p := filepath.Join(r[1], path[len(r[0]):])
			if !slices.Contains(out, p) {
				out = append(out, p)
			}
		}
	}
	if len(out) == 0 {
		return append(out, path)
	}
	return out
}

func appendGivenFiltered(out []string, real [][2]string, directOnly []bool, path string) []string {
	matchedAny := false
	for i, r := range real {
		if !within(r[0], path) {
			continue
		}
		matchedAny = true
		if i < len(directOnly) && directOnly[i] && path != r[0] && filepath.Dir(path) != r[0] {
			continue
		}
		p := filepath.Join(r[1], path[len(r[0]):])
		if !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	if !matchedAny {
		return append(out, path)
	}
	return out
}

// canonicalDarwinPath resolves symlinks, APFS/HFS+ canonical casing, and
// Unicode normalization for path (or its longest existing ancestor) using
// fcntl(F_GETPATH), falling back to evalExistingSymlinks if inaccessible.
func canonicalDarwinPath(path string) string {
	var tail []string
	for cur := path; ; {
		if rp, ok := getDarwinPath(cur); ok {
			for i := len(tail) - 1; i >= 0; i-- {
				rp = filepath.Join(rp, tail[i])
			}
			return rp
		}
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

func getDarwinPath(p string) (string, bool) {
	fd, err := syscall.Open(p, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NONBLOCK, 0)
	if err != nil {
		return "", false
	}
	defer syscall.Close(fd)
	var buf [1024]byte // MAXPATHLEN on macOS
	_, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), uintptr(syscall.F_GETPATH), uintptr(unsafe.Pointer(&buf[0])))
	if errno != 0 {
		return "", false
	}
	if i := bytes.IndexByte(buf[:], 0); i >= 0 {
		return string(buf[:i]), true
	}
	return "", false
}

func (s *fsevents) watch(dirs []string) error {
	return s.watchDirs(dirs, nil, false)
}

func (s *fsevents) watchWithParents(dirs, parents []string) error {
	return s.watchDirs(dirs, parents, false)
}

func (s *fsevents) watchDirs(dirs, parents []string, force bool) error {
	var entryRoots []string
	if s.recursive {
		entryRoots = roots(dirs)
	} else {
		entryRoots = make([]string, 0, len(dirs))
		for _, d := range dirs {
			if d != "" {
				entryRoots = append(entryRoots, filepath.Clean(d))
			}
		}
		slices.Sort(entryRoots)
		entryRoots = slices.Compact(entryRoots)
	}
	// Keep parent-only dirs that are not already covered by a recursive entry root.
	var parentRoots []string
	if len(parents) > 0 {
		pClean := make([]string, 0, len(parents))
		for _, p := range parents {
			if p == "" {
				continue
			}
			p = filepath.Clean(p)
			covered := false
			if s.recursive {
				for _, er := range entryRoots {
					if within(er, p) {
						covered = true
						break
					}
				}
			} else {
				_, covered = slices.BinarySearch(entryRoots, p)
			}
			if !covered {
				pClean = append(pClean, p)
			}
		}
		slices.Sort(pClean)
		parentRoots = slices.Compact(pClean)
	}

	allRoots := make([]string, 0, len(entryRoots)+len(parentRoots))
	allRoots = append(allRoots, entryRoots...)
	allRoots = append(allRoots, parentRoots...)
	rs := roots(allRoots)

	type realItem struct {
		real       string
		given      string
		directOnly bool
	}

	// Build mapping entries for every entryRoot (recursive if s.recursive,
	// else directOnly) and every parentRoot (always directOnly).
	// Because rs may collapse a child into a parentRoot, keep explicit
	// mappings for both so appendGivenFiltered passes recursive entries
	// below entryRoots while filtering unrelated siblings under parentRoots.
	s.mu.Lock()
	defer s.mu.Unlock()
	if !force && !s.needRecreate.Load() && slices.Equal(rs, s.roots) && slices.Equal(dirs, s.lastDirs) && slices.Equal(parents, s.lastParents) && s.stream != 0 {
		return nil
	}
	s.needRecreate.Store(false)

	var items []realItem
	addMapping := func(r string, direct bool) {
		if strings.IndexByte(r, 0) >= 0 {
			return
		}
		abs := r
		if !filepath.IsAbs(r) {
			if a, err := filepath.Abs(r); err == nil {
				abs = a
			}
		}
		rp := canonicalDarwinPath(abs)
		items = append(items, realItem{real: rp, given: r, directOnly: direct})
	}
	for _, r := range entryRoots {
		addMapping(r, !s.recursive)
	}
	for _, r := range parentRoots {
		addMapping(r, true)
	}

	strs := make([]uintptr, 0, len(rs))
	defer func() {
		for _, c := range strs {
			fse.cfRelease(c)
		}
	}()
	for _, r := range rs {
		if strings.IndexByte(r, 0) >= 0 {
			continue
		}
		abs := r
		if !filepath.IsAbs(r) {
			if a, err := filepath.Abs(r); err == nil {
				abs = a
			}
		}
		c := fse.cfString(0, abs, cfStringEncodingUTF8)
		if c == 0 {
			return fmt.Errorf("FSEvents: cannot make a string of %s", r)
		}
		strs = append(strs, c)
	}
	slices.SortFunc(items, func(a, b realItem) int {
		if d := len(b.real) - len(a.real); d != 0 {
			return d
		}
		if c := strings.Compare(a.real, b.real); c != 0 {
			return c
		}
		return strings.Compare(a.given, b.given)
	})
	real := make([][2]string, len(items))
	directOnly := make([]bool, len(items))
	for i, it := range items {
		real[i] = [2]string{it.real, it.given}
		directOnly[i] = it.directOnly
	}
	s.rmu.Lock()
	prevReal := s.real
	prevDirect := s.directOnly
	s.real = real
	s.directOnly = directOnly
	s.rmu.Unlock()
	restoreReal := func() {
		s.rmu.Lock()
		s.real = prevReal
		s.directOnly = prevDirect
		s.rmu.Unlock()
	}
	var stream uintptr
	if len(strs) > 0 {
		arr := fse.cfArray(0, &strs[0], len(strs), fse.arrayCallbacks)
		if arr == 0 {
			restoreReal()
			return fmt.Errorf("FSEvents: cannot make an array")
		}
		ctx := fsContext{info: s.key}
		stream = fse.create(0, fse.callback, &ctx, arr, eventIDSinceNow, latency, createNoDefer|createWatchRoot|createFileEvents)
		fse.cfRelease(arr)
		if stream == 0 {
			restoreReal()
			return fmt.Errorf("FSEvents: FSEventStreamCreate failed")
		}
		fse.setQueue(stream, fse.queue)
		if !fse.start(stream) {
			fse.invalidate(stream)
			fse.release(stream)
			restoreReal()
			return fmt.Errorf("FSEvents: FSEventStreamStart failed")
		}
	}
	// The old stream stops once the new one runs, so nothing between
	// them is missed.
	if s.stream != 0 {
		stopStream(s.stream)
	}
	s.stream, s.roots = stream, rs
	s.lastDirs = slices.Clone(dirs)
	s.lastParents = slices.Clone(parents)
	return nil
}

func stopStream(stream uintptr) {
	fse.stop(stream)
	fse.invalidate(stream)
	fse.release(stream)
}

func (s *fsevents) close() {
	fse.mu.Lock()
	delete(fse.streams, s.key)
	fse.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stream != 0 {
		stopStream(s.stream)
		s.stream = 0
	}
}
