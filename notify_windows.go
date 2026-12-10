package fswatch

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"unsafe"
)

// On Windows the source is ReadDirectoryChangesW on each root, the fewest
// directories whose trees hold those watched, with the whole tree below
// each watched by the one call. The reads are overlapped and complete on
// one I/O completion port, which one goroutine waits on. A read whose
// records did not fit its buffer completes with none, which is reported
// as lost events: the watcher rescans everything.

const rdcwMask = syscall.FILE_NOTIFY_CHANGE_FILE_NAME | syscall.FILE_NOTIFY_CHANGE_DIR_NAME |
	syscall.FILE_NOTIFY_CHANGE_SIZE | syscall.FILE_NOTIFY_CHANGE_LAST_WRITE |
	syscall.FILE_NOTIFY_CHANGE_CREATION

// rdcwBufSize is the size of a read's buffer, at most 64 KiB, the most a
// network share takes.
const rdcwBufSize = 64 << 10

// errorDirectory is Windows ERROR_DIRECTORY (267): "The directory name is invalid."
const errorDirectory syscall.Errno = 267

var (
	_ source           = (*rdcw)(nil)
	_ treeSource       = (*rdcw)(nil)
	_ parentWatcher    = (*rdcw)(nil)
	_ treeRootSource   = (*rdcw)(nil)
	_ pathFilterSetter = (*rdcw)(nil)
)

// winLongPath adds the Windows extended-length prefix (\\?\ or \\?\UNC\) when
// path approaches MAX_PATH so syscall.CreateFile matches os.Stat/os.Open.
func winLongPath(path string) string {
	if len(path) < 248 || strings.HasPrefix(path, `\\?\`) {
		return path
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return path
	}
	if len(abs) < 248 || strings.HasPrefix(abs, `\\?\`) {
		return path
	}
	if strings.HasPrefix(abs, `\\`) {
		return `\\?\UNC\` + abs[2:]
	}
	return `\\?\` + abs
}

// rdcwDir is one root being read. The kernel writes into buf and ov while
// a read is pending, so a dir stays referenced, in rdcw.dirs, until its
// read completes, cancelled or not.
type rdcwDir struct {
	buf     [rdcwBufSize]byte // first, for the alignment it needs
	ov      syscall.Overlapped
	path    string
	h       syscall.Handle
	subtree bool // true to watch subdirectories recursively
	pending bool // a read is issued and has not completed
	dropped bool // to be closed when its read completes
}

type rdcw struct {
	queue
	port      syscall.Handle
	recursive bool
	// filter, when set, drops paths in loop before they are queued; see
	// pathFilterSetter.
	filter atomic.Pointer[func(string) bool]

	mu         sync.Mutex
	dirs       map[*syscall.Overlapped]*rdcwDir
	roots      map[string]*rdcwDir
	isTree     bool
	closing    bool
	closedOnce sync.Once
	closed     chan struct{} // closed once all reads completed or the close grace period elapsed
	done       chan struct{} // closed when loop exits and port is closed
}

// The completion port's functions, which package syscall declares with
// a key of the wrong size.
var (
	kernel32                       = syscall.NewLazyDLL("kernel32.dll")
	procCreateIoCompletionPort     = kernel32.NewProc("CreateIoCompletionPort")
	procGetQueuedCompletionStatus  = kernel32.NewProc("GetQueuedCompletionStatus")
	procPostQueuedCompletionStatus = kernel32.NewProc("PostQueuedCompletionStatus")
	procGetOverlappedResult        = kernel32.NewProc("GetOverlappedResult")
)

func getOverlappedResult(h syscall.Handle, ov *syscall.Overlapped, n *uint32, wait bool) error {
	var b uintptr
	if wait {
		b = 1
	}
	r, _, err := procGetOverlappedResult.Call(uintptr(h), uintptr(unsafe.Pointer(ov)), uintptr(unsafe.Pointer(n)), b)
	if r == 0 {
		return err
	}
	return nil
}

func createIoCompletionPort(file, port syscall.Handle, key uintptr, threads uint32) (syscall.Handle, error) {
	r, _, err := procCreateIoCompletionPort.Call(uintptr(file), uintptr(port), key, uintptr(threads))
	if r == 0 {
		return 0, err
	}
	return syscall.Handle(r), nil
}

func getQueuedCompletionStatus(port syscall.Handle, n *uint32, key *uintptr, ov **syscall.Overlapped, timeout uint32) error {
	r, _, err := procGetQueuedCompletionStatus.Call(uintptr(port), uintptr(unsafe.Pointer(n)),
		uintptr(unsafe.Pointer(key)), uintptr(unsafe.Pointer(ov)), uintptr(timeout))
	if r == 0 {
		return err
	}
	return nil
}

func postQueuedCompletionStatus(port syscall.Handle, n uint32, key uintptr, ov *syscall.Overlapped) error {
	r, _, err := procPostQueuedCompletionStatus.Call(uintptr(port), uintptr(n), key, uintptr(unsafe.Pointer(ov)))
	if r == 0 {
		return err
	}
	return nil
}

func newSource(recursive bool, _ func(string) bool) (source, error) {
	port, err := createIoCompletionPort(syscall.InvalidHandle, 0, 0, 1)
	if err != nil {
		return nil, fmt.Errorf("CreateIoCompletionPort: %w", err)
	}
	s := &rdcw{
		queue:     newQueue(),
		port:      port,
		recursive: recursive,
		dirs:      map[*syscall.Overlapped]*rdcwDir{},
		roots:     map[string]*rdcwDir{},
		closed:    make(chan struct{}),
		done:      make(chan struct{}),
	}
	go s.loop()
	return s, nil
}

func (s *rdcw) setPathFilter(fn func(string) bool) {
	if fn == nil {
		s.filter.Store(nil)
		return
	}
	s.filter.Store(&fn)
}

func (s *rdcw) watchesSubtrees() bool             { return s.recursive }
func (s *rdcw) watchesExistingRootDeletion() bool { return false }

func (s *rdcw) watch(dirs []string) error {
	return s.watchRoots(dirs, nil, false)
}

func (s *rdcw) watchWithParents(dirs, parents []string) error {
	return s.watchRoots(dirs, parents, false)
}

// watchTrees validates that every explicit root exists and is a directory
// before watching them, so a Tree reports ErrUnwatched instead of
// silently succeeding on missing or non-directory roots.
func (s *rdcw) watchTrees(dirs []string, _ int) error {
	for _, r := range dirs {
		if r == "" {
			continue
		}
		fi, err := os.Stat(r)
		if err != nil {
			return fmt.Errorf("watching %s: %w", r, err)
		}
		if !fi.IsDir() {
			return fmt.Errorf("watching %s: %w", r, errorDirectory)
		}
	}
	return s.watchRoots(dirs, nil, true)
}

func (s *rdcw) watchRoots(dirs, parents []string, strict bool) error {
	watchSubtree := strict || s.recursive
	var entryRoots []string
	if watchSubtree {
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
	want := make(map[string]bool, len(entryRoots)+len(parents))
	for _, r := range entryRoots {
		want[r] = watchSubtree
	}
	for _, p := range parents {
		if p == "" {
			continue
		}
		c := filepath.Clean(p)
		if _, exists := want[c]; exists {
			continue
		}
		if watchSubtree {
			covered := false
			for _, er := range entryRoots {
				if within(er, c) {
					covered = true
					break
				}
			}
			if covered {
				continue
			}
		}
		want[c] = false // parent-only: never watch sibling subtrees recursively
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		if strict {
			return os.ErrClosed
		}
		return nil
	}
	if strict {
		s.isTree = true
	}
	// Open new or mode-changed roots before dropping old ones so events
	// during a root transition are not missed between cancelling and re-issuing reads.
	var opened []string
	var replacedOld []*rdcwDir
	for r, sub := range want {
		if cur, ok := s.roots[r]; ok && cur.subtree == sub {
			continue
		}
		d, err := s.open(r, sub)
		if err != nil {
			if !strict && (errors.Is(err, syscall.ERROR_FILE_NOT_FOUND) || errors.Is(err, syscall.ERROR_PATH_NOT_FOUND) ||
				(!sub && errors.Is(err, syscall.ERROR_ACCESS_DENIED))) {
				continue
			}
			for _, o := range opened {
				s.drop(s.roots[o])
				delete(s.roots, o)
			}
			return err
		}
		if cur, ok := s.roots[r]; ok {
			replacedOld = append(replacedOld, cur)
		}
		s.roots[r] = d
		opened = append(opened, r)
	}
	for _, old := range replacedOld {
		s.drop(old)
	}
	for r, d := range s.roots {
		if _, ok := want[r]; !ok {
			s.drop(d)
			delete(s.roots, r)
		}
	}
	return nil
}

// open starts reading the changes below path. s.mu is held.
func (s *rdcw) open(path string, subtree bool) (*rdcwDir, error) {
	p, err := syscall.UTF16PtrFromString(winLongPath(path))
	if err != nil {
		return nil, err
	}
	h, err := syscall.CreateFile(p, syscall.FILE_LIST_DIRECTORY,
		syscall.FILE_SHARE_READ|syscall.FILE_SHARE_WRITE|syscall.FILE_SHARE_DELETE,
		nil, syscall.OPEN_EXISTING, syscall.FILE_FLAG_BACKUP_SEMANTICS|syscall.FILE_FLAG_OVERLAPPED, 0)
	if err != nil {
		return nil, fmt.Errorf("watching %s: %w", path, err)
	}
	if _, err := createIoCompletionPort(h, s.port, 0, 0); err != nil {
		syscall.CloseHandle(h)
		return nil, fmt.Errorf("watching %s: %w", path, err)
	}
	d := &rdcwDir{path: path, h: h, subtree: subtree}
	s.dirs[&d.ov] = d
	if err := s.read(d); err != nil {
		delete(s.dirs, &d.ov)
		syscall.CloseHandle(h)
		return nil, fmt.Errorf("watching %s: %w", path, err)
	}
	return d, nil
}

// read issues the next read on d. s.mu is held.
func (s *rdcw) read(d *rdcwDir) error {
	d.ov = syscall.Overlapped{}
	err := syscall.ReadDirectoryChanges(d.h, &d.buf[0], rdcwBufSize, d.subtree, rdcwMask, nil, &d.ov, 0)
	if err != nil {
		return err
	}
	d.pending = true
	return nil
}

// drop stops reading d: its read is cancelled and it is closed when the
// cancellation completes. s.mu is held.
func (s *rdcw) drop(d *rdcwDir) {
	d.dropped = true
	if d.pending {
		syscall.CancelIoEx(d.h, &d.ov)
		return
	}
	syscall.CloseHandle(d.h)
	delete(s.dirs, &d.ov)
}

func (s *rdcw) signalClosed() {
	s.closedOnce.Do(func() { close(s.closed) })
}

func (s *rdcw) loop() {
	defer func() {
		s.mu.Lock()
		s.closing = true
		pending := make([]*rdcwDir, 0, len(s.dirs))
		for _, d := range s.dirs {
			pending = append(pending, d)
		}
		s.roots = nil
		s.mu.Unlock()
		// Wait for every in-flight overlapped read to finish cancelling while
		// s.dirs still holds references to each rdcwDir (buf + ov), so the
		// kernel never writes to reclaimed Go memory.
		for _, d := range pending {
			if d.pending {
				_ = syscall.CancelIoEx(d.h, &d.ov)
				var n uint32
				_ = getOverlappedResult(d.h, &d.ov, &n, true)
				d.pending = false
			}
			syscall.CloseHandle(d.h)
		}
		s.mu.Lock()
		clear(s.dirs)
		s.mu.Unlock()
		syscall.CloseHandle(s.port)
		s.signalClosed()
		close(s.done)
	}()
	wait := uint32(syscall.INFINITE)
	timedOut := false
	for {
		var n uint32
		var key uintptr
		var ov *syscall.Overlapped
		err := getQueuedCompletionStatus(s.port, &n, &key, &ov, wait)
		s.mu.Lock()
		if s.closing && !timedOut {
			wait = 1000
		}
		if ov == nil {
			if s.closing {
				if len(s.dirs) == 0 {
					s.mu.Unlock()
					return
				}
				if errors.Is(err, syscall.Errno(syscall.WAIT_TIMEOUT)) {
					// Let close() return while we keep draining completions
					// in the background so handles and 64 KiB buffers are
					// closed and freed as soon as the kernel finishes.
					timedOut = true
					wait = syscall.INFINITE
					s.mu.Unlock()
					s.signalClosed()
					continue
				}
				if err != nil {
					s.mu.Unlock()
					return
				}
				s.mu.Unlock()
				continue
			}
			if err != nil {
				s.closing = true
				s.mu.Unlock()
				s.fail(fmt.Errorf("GetQueuedCompletionStatus: %w", err))
				return
			}
			s.mu.Unlock()
			continue
		}
		d := s.dirs[ov]
		if d == nil {
			s.mu.Unlock()
			continue
		}
		d.pending = false
		if d.dropped || s.closing {
			syscall.CloseHandle(d.h)
			delete(s.dirs, ov)
			done := s.closing && len(s.dirs) == 0
			s.mu.Unlock()
			if done {
				return
			}
			continue
		}
		var events []string
		switch {
		case err != nil || n == 0:
			// The buffer overflowed (n is 0), or the read failed, as when
			// the root itself is deleted.
			events = nil
		case s.isAll():
			// Queue already marked overflowed; skip parsing until take().
			events = nil
		default:
			events = parseNotify(d.path, d.buf[:n])
		}
		var rerr error
		var failedPath string
		var failedSubtree bool
		var isTree bool
		if rerr = s.read(d); rerr != nil {
			// Re-arming failed: close the handle and drop the root.
			syscall.CloseHandle(d.h)
			delete(s.dirs, ov)
			delete(s.roots, d.path)
			failedPath = d.path
			failedSubtree = d.subtree
			isTree = s.isTree
		}
		s.mu.Unlock()
		if rerr != nil {
			if fi, serr := os.Stat(failedPath); serr == nil && fi.IsDir() {
				// Root directory was atomically replaced; try re-opening it
				// instead of permanently falling back to polling / ErrUnwatched.
				s.mu.Lock()
				var reopenErr error
				if !s.closing {
					if _, exists := s.roots[failedPath]; !exists {
						if nd, oerr := s.open(failedPath, failedSubtree); oerr == nil {
							s.roots[failedPath] = nd
						} else {
							reopenErr = oerr
						}
					}
				}
				s.mu.Unlock()
				if reopenErr == nil {
					s.lost()
					continue
				}
			} else if !isTree && errors.Is(serr, os.ErrNotExist) {
				s.lost()
				continue
			}
			s.fail(fmt.Errorf("watching %s: %w", failedPath, rerr))
			continue
		}
		if err != nil || n == 0 {
			s.lost()
			continue
		}
		if fp := s.filter.Load(); fp != nil {
			events = filterPaths(events, *fp)
		}
		s.pushBatch(events)
	}
}

// filterPaths drops, in place, the paths fn reports true for.
func filterPaths(paths []string, fn func(string) bool) []string {
	kept := paths[:0]
	for _, p := range paths {
		if !fn(p) {
			kept = append(kept, p)
		}
	}
	clear(paths[len(kept):])
	return kept
}

// parseNotify returns the paths named by the FILE_NOTIFY_INFORMATION
// records in buf, below root.
func parseNotify(root string, buf []byte) []string {
	const headerSize = 12 // NextEntryOffset (4) + Action (4) + FileNameLength (4)
	var out []string
	var stackU16 [260]uint16
	for off := 0; off+headerSize <= len(buf); {
		next := binary.LittleEndian.Uint32(buf[off:])
		nameLen := binary.LittleEndian.Uint32(buf[off+8:])
		avail := len(buf) - (off + headerSize)
		if uint64(nameLen) > uint64(avail) || nameLen%2 != 0 {
			break
		}
		nameBytes := buf[off+headerSize : off+headerSize+int(nameLen)]
		n16 := len(nameBytes) / 2
		var u16 []uint16
		if n16 <= len(stackU16) {
			u16 = stackU16[:n16]
		} else {
			u16 = make([]uint16, n16)
		}
		for i := range u16 {
			u16[i] = binary.LittleEndian.Uint16(nameBytes[2*i:])
		}
		out = append(out, filepath.Join(root, syscall.UTF16ToString(u16)))
		if next == 0 {
			break
		}
		if uint64(next) < uint64(headerSize)+uint64(nameLen) || uint64(next) > uint64(len(buf)-off) {
			break
		}
		off += int(next)
	}
	return out
}

func (s *rdcw) close() {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		<-s.closed
		return
	}
	s.closing = true
	for _, d := range s.dirs {
		if !d.dropped {
			s.drop(d)
		}
	}
	s.roots = nil
	postQueuedCompletionStatus(s.port, 0, 0, nil)
	s.mu.Unlock()
	<-s.closed
}
