package fswatch

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"unsafe"
)

// On Linux the source is inotify, which watches one directory at a time:
// each directory the watcher names, once, never a file in it. For a
// recursive watch it also watches each directory created or moved into
// one of them, at once, so that a new directory's files are reported from
// the start. The descriptor is non-blocking and read through the
// runtime's poller, so closing it ends the reader.
//
// A queue overflow (IN_Q_OVERFLOW) is reported as lost events and
// triggers a watch rebuild so directories created or replaced during the
// overflow are watched. Running out of watches (ENOSPC) is the source
// failing, which has the watcher poll instead, saying how to raise the
// limit.

const inotifyMask = syscall.IN_CREATE | syscall.IN_DELETE | syscall.IN_MODIFY | syscall.IN_CLOSE_WRITE |
	syscall.IN_ATTRIB | syscall.IN_MOVED_FROM | syscall.IN_MOVED_TO |
	syscall.IN_DELETE_SELF | syscall.IN_MOVE_SELF | syscall.IN_ONLYDIR

// errWatchLimit is inotify running out of watches.
var errWatchLimit = errors.New("inotify: the watch limit is reached (raise it with sysctl fs.inotify.max_user_watches=524288, " +
	"or in /etc/sysctl.d)")

var (
	_ source        = (*inotify)(nil)
	_ treeSource    = (*inotify)(nil)
	_ parentWatcher = (*inotify)(nil)
)

type dirID struct {
	dev uint64
	ino uint64
}

type wdInfo struct {
	dir   string
	id    dirID
	hasID bool
}

func statDirID(dir string) (dirID, bool) {
	fi, err := os.Stat(dir)
	if err != nil {
		return dirID{}, false
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return dirID{}, false
	}
	return dirID{dev: uint64(st.Dev), ino: uint64(st.Ino)}, true
}

type inotify struct {
	queue
	f         *os.File
	recursive bool
	skip      func(path string) bool
	closing   atomic.Bool
	done      chan struct{} // closed when the reader returns

	addWatchFn func(dir string) (int, error)
	rmWatchFn  func(wd int32)

	mu      sync.Mutex
	wds     map[int32][]wdInfo // a watch's directories and identities (multiple aliases may share one wd)
	dirs    map[string]int32   // a directory's watch
	asked   map[string]bool    // directories explicitly watched (recursive when s.recursive)
	parents map[string]bool    // root-parent directories watched non-recursively
	maxDirs int                // if > 0, upper bound on watched directories
}

func newSource(recursive bool, skip func(string) bool) (source, error) {
	fd, err := syscall.InotifyInit1(syscall.IN_CLOEXEC | syscall.IN_NONBLOCK)
	if err != nil {
		return nil, fmt.Errorf("inotify: %w", err)
	}
	s := &inotify{
		queue:     newQueue(),
		f:         os.NewFile(uintptr(fd), "inotify"),
		recursive: recursive,
		skip:      skip,
		done:      make(chan struct{}),
		wds:       map[int32][]wdInfo{},
		dirs:      map[string]int32{},
		asked:     map[string]bool{},
		parents:   map[string]bool{},
	}
	go s.read()
	return s, nil
}

func (s *inotify) doAddWatch(dir string) (int, error) {
	if s.addWatchFn != nil {
		return s.addWatchFn(dir)
	}
	return s.addWatch(dir)
}

func (s *inotify) doRmWatch(wd int32) {
	if s.rmWatchFn != nil {
		s.rmWatchFn(wd)
		return
	}
	s.rmWatch(wd)
}

func (s *inotify) addWatch(dir string) (int, error) {
	raw, err := s.f.SyscallConn()
	if err != nil {
		return 0, err
	}
	var wd int
	var werr error
	if err := raw.Control(func(fd uintptr) {
		wd, werr = syscall.InotifyAddWatch(int(fd), dir, inotifyMask)
	}); err != nil {
		return 0, err
	}
	return wd, werr
}

func (s *inotify) rmWatch(wd int32) {
	raw, err := s.f.SyscallConn()
	if err != nil {
		return
	}
	_ = raw.Control(func(fd uintptr) {
		syscall.InotifyRmWatch(int(fd), uint32(wd))
	})
}

func (s *inotify) watch(dirs []string) error {
	return s.watchWithParents(dirs, nil)
}

// watchWithParents replaces the watched directories. Entries in dirs are
// watched recursively when s.recursive is set; entries in parents (not
// also in dirs) are watched only for direct root appearance/disappearance
// without recursively watching sibling subdirectories created inside them.
func (s *inotify) watchWithParents(dirs, parents []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	asked := make(map[string]bool, len(dirs))
	for _, d := range dirs {
		if d != "" {
			asked[filepath.Clean(d)] = true
		}
	}
	onlyParents := make(map[string]bool, len(parents))
	for _, p := range parents {
		if p == "" {
			continue
		}
		c := filepath.Clean(p)
		if !asked[c] {
			onlyParents[c] = true
		}
	}
	// A directory no longer asked for goes, unless it was dynamically
	// added below one that is still recursively watched.
	var drop []string
	for d := range s.dirs {
		if asked[d] || onlyParents[d] {
			continue
		}
		if !s.asked[d] && !s.parents[d] && s.below(asked, d) {
			continue
		}
		drop = append(drop, d)
	}
	for _, d := range drop {
		s.removeAlias(d)
	}
	s.asked = asked
	s.parents = onlyParents
	for d := range asked {
		if err := s.add(d); err != nil {
			return err
		}
	}
	for p := range onlyParents {
		if err := s.add(p); err != nil {
			return err
		}
	}
	return nil
}

// errTooManyDirs is a tree with more directories than a Tree may watch.
var errTooManyDirs = errors.New("more directories than are watched")

// watchTrees watches every directory below roots, except those skip
// leaves out with all below them, as a Tree asks: inotify follows a
// directory, not a tree. Each directory is watched before its entries
// are read so subdirectories created during the walk are not missed.
// Explicit root symlinks are followed; missing or non-directory roots
// return an error. If maxDirs or the kernel watch limit is exceeded,
// watches added during the call are rolled back.
func (s *inotify) watchTrees(roots []string, maxDirs int) error {
	if s.closing.Load() {
		return os.ErrClosed
	}
	cleanRoots := make([]string, 0, len(roots))
	for _, r := range roots {
		if r != "" {
			cleanRoots = append(cleanRoots, filepath.Clean(r))
		}
	}
	slices.Sort(cleanRoots)
	cleanRoots = slices.Compact(cleanRoots)

	// Validate explicit roots upfront (following symlinks).
	for _, r := range cleanRoots {
		fi, err := os.Stat(r)
		if err != nil {
			return fmt.Errorf("%s: %w", r, err)
		}
		if !fi.IsDir() {
			return fmt.Errorf("%s: %w", r, syscall.ENOTDIR)
		}
	}

	s.mu.Lock()
	prevAsked := s.asked
	prevParents := s.parents
	prevMaxDirs := s.maxDirs
	prevDirs := make(map[string]bool, len(s.dirs))
	for d := range s.dirs {
		prevDirs[d] = true
	}
	// Expose new roots in s.asked during the walk so concurrent
	// dirAppeared events below them install watches immediately.
	mergedAsked := maps.Clone(prevAsked)
	if mergedAsked == nil {
		mergedAsked = make(map[string]bool, len(cleanRoots))
	}
	for _, r := range cleanRoots {
		mergedAsked[r] = true
	}
	s.asked = mergedAsked
	s.maxDirs = 0
	s.mu.Unlock()

	wanted := make(map[string]bool)
	added := make(map[string]bool)
	rollback := func() {
		s.mu.Lock()
		for d := range added {
			s.removeAlias(d)
		}
		// Drop any watches dynamically added during this failed walk.
		var extra []string
		for d := range s.dirs {
			if !prevDirs[d] && !prevAsked[d] && !prevParents[d] && !s.below(prevAsked, d) {
				extra = append(extra, d)
			}
		}
		for _, d := range extra {
			s.removeAlias(d)
		}
		s.asked = prevAsked
		s.parents = prevParents
		s.maxDirs = prevMaxDirs
		s.mu.Unlock()
	}

	for _, root := range cleanRoots {
		stack := []string{root}
		for len(stack) > 0 {
			p := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if wanted[p] {
				continue
			}
			if maxDirs > 0 && len(wanted) >= maxDirs {
				rollback()
				return fmt.Errorf("%s: %w (%d)", root, errTooManyDirs, maxDirs)
			}
			strict := p == root
			s.mu.Lock()
			_, existed := s.dirs[p]
			err := s.addLocked(p, strict)
			if err == nil && !existed {
				if _, now := s.dirs[p]; now {
					added[p] = true
				}
			}
			s.mu.Unlock()
			if err != nil {
				rollback()
				return fmt.Errorf("%s: %w", root, err)
			}
			wanted[p] = true

			entries, err := os.ReadDir(p)
			if err != nil {
				if strict {
					rollback()
					return fmt.Errorf("%s: %w", root, err)
				}
				continue
			}
			for _, de := range entries {
				if !de.IsDir() {
					continue
				}
				child := filepath.Join(p, de.Name())
				if s.skip != nil && s.skip(child) {
					continue
				}
				stack = append(stack, child)
			}
		}
	}

	newAsked := make(map[string]bool, len(cleanRoots))
	for _, r := range cleanRoots {
		newAsked[r] = true
	}

	s.mu.Lock()
	var drop []string
	kept := 0
	for d := range s.dirs {
		if wanted[d] || (!prevDirs[d] && s.below(newAsked, d)) {
			kept++
			continue
		}
		drop = append(drop, d)
	}
	if maxDirs > 0 && kept > maxDirs {
		s.mu.Unlock()
		rollback()
		return fmt.Errorf("%w (%d)", errTooManyDirs, maxDirs)
	}
	for _, d := range drop {
		s.removeAlias(d)
	}
	s.asked = newAsked
	s.parents = map[string]bool{}
	s.maxDirs = maxDirs
	s.mu.Unlock()
	return nil
}

// below reports whether dir is strictly below one of dirs.
func (s *inotify) below(dirs map[string]bool, dir string) bool {
	if len(dirs) == 0 {
		return false
	}
	for d := filepath.Dir(dir); d != dir; dir, d = d, filepath.Dir(d) {
		if dirs[d] {
			return true
		}
	}
	return false
}

// add watches dir; a directory that does not exist is not an error.
// s.mu is held.
func (s *inotify) add(dir string) error {
	return s.addLocked(dir, false)
}

// addLocked watches dir. When strict is true, missing/non-dir/unreadable
// errors are returned instead of ignored. s.mu is held.
func (s *inotify) addLocked(dir string, strict bool) error {
	if s.closing.Load() {
		return os.ErrClosed
	}
	if _, ok := s.dirs[dir]; ok {
		return nil
	}
	if s.maxDirs > 0 && len(s.dirs) >= s.maxDirs {
		return errTooManyDirs
	}
	wd, err := s.doAddWatch(dir)
	switch {
	case errors.Is(err, syscall.ENOSPC):
		return errWatchLimit
	case errors.Is(err, os.ErrClosed):
		return os.ErrClosed
	case !strict && (errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ENOTDIR) || errors.Is(err, syscall.EACCES)):
		return nil
	case err != nil:
		return fmt.Errorf("inotify: %s: %w", dir, err)
	}
	id, hasID := statDirID(dir)
	wd32 := int32(wd)
	info := wdInfo{dir: dir, id: id, hasID: hasID}
	list := s.wds[wd32]
	replaced := false
	for i := range list {
		if list[i].dir == dir {
			list[i] = info
			replaced = true
			break
		}
	}
	if !replaced {
		s.wds[wd32] = append(list, info)
	}
	s.dirs[dir] = wd32
	return nil
}

// removeAlias unregisters dir and removes the underlying kernel watch
// once no aliases remain on it. s.mu is held.
func (s *inotify) removeAlias(dir string) {
	wd, ok := s.dirs[dir]
	if !ok {
		return
	}
	delete(s.dirs, dir)
	list := slices.DeleteFunc(s.wds[wd], func(info wdInfo) bool {
		return info.dir == dir
	})
	if len(list) == 0 {
		delete(s.wds, wd)
		s.doRmWatch(wd)
	} else {
		s.wds[wd] = list
	}
}

// forgetWD drops wd and all of its directory aliases from the maps
// without calling rmWatch (the kernel has already removed wd). s.mu is held.
func (s *inotify) forgetWD(wd int32) {
	for _, info := range s.wds[wd] {
		if s.dirs[info.dir] == wd {
			delete(s.dirs, info.dir)
		}
	}
	delete(s.wds, wd)
}

// addTree watches a directory that appeared, and those below it, and
// reports what is in them already: files made before the watch was in
// place.
func (s *inotify) addTree(dir string) {
	if s.closing.Load() {
		return
	}
	filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if s.closing.Load() {
			return filepath.SkipAll
		}
		if err != nil {
			return nil //nolint:nilerr // an unreadable entry is skipped; the walk goes on
		}
		if p != dir {
			s.push(p)
		}
		if !d.IsDir() {
			return nil
		}
		if p != dir && s.skip != nil && s.skip(p) {
			return filepath.SkipDir
		}
		s.mu.Lock()
		err = s.add(p)
		s.mu.Unlock()
		if errors.Is(err, errWatchLimit) || errors.Is(err, errTooManyDirs) {
			s.fail(err)
			return filepath.SkipAll
		}
		if err != nil {
			if s.closing.Load() || errors.Is(err, os.ErrClosed) {
				return filepath.SkipAll
			}
			s.lost() // the scan, and the safety net, still see changes
			return filepath.SkipAll
		}
		return nil
	})
}

func (s *inotify) read() {
	defer close(s.done)
	buf := make([]byte, 64<<10)
	for {
		n, err := s.f.Read(buf)
		if err != nil {
			if !s.closing.Load() {
				s.fail(fmt.Errorf("inotify: %w", err))
			}
			return
		}
		s.parseEvents(buf[:n])
	}
}

func (s *inotify) parseEvents(buf []byte) {
	off := 0
	for off+syscall.SizeofInotifyEvent <= len(buf) {
		ev := (*syscall.InotifyEvent)(unsafe.Pointer(&buf[off]))
		avail := len(buf) - (off + syscall.SizeofInotifyEvent)
		if uint64(ev.Len) > uint64(avail) {
			s.lost()
			return
		}
		nameEnd := off + syscall.SizeofInotifyEvent + int(ev.Len)
		name := buf[off+syscall.SizeofInotifyEvent : nameEnd]
		off = nameEnd
		if i := bytes.IndexByte(name, 0); i >= 0 {
			name = name[:i]
		}
		s.event(ev.Wd, ev.Mask, string(name))
	}
	if off < len(buf) {
		s.lost()
	}
}

func (s *inotify) event(wd int32, mask uint32, name string) {
	if mask&syscall.IN_Q_OVERFLOW != 0 {
		s.lost()
		s.rebuild()
		return
	}
	var single [1]wdInfo
	var infos []wdInfo
	s.mu.Lock()
	if list := s.wds[wd]; len(list) == 1 {
		single[0] = list[0]
		infos = single[:]
	} else if len(list) > 1 {
		infos = slices.Clone(list)
	}
	if len(infos) > 0 && mask&(syscall.IN_IGNORED|syscall.IN_DELETE_SELF) != 0 {
		// Gone, and its watch with it.
		s.forgetWD(wd)
	}
	var readd []string
	if len(infos) > 0 && mask&syscall.IN_MOVE_SELF != 0 {
		readd = s.movedSelf(wd, infos)
	}
	s.mu.Unlock()
	if len(infos) == 0 {
		return
	}
	checkDirAppeared := s.recursive && mask&syscall.IN_ISDIR != 0 && mask&(syscall.IN_CREATE|syscall.IN_MOVED_TO) != 0 && name != ""
	var appeared []string
	if checkDirAppeared && len(infos) > 1 {
		appeared = make([]string, 0, len(infos))
	}
	var singleAppeared string
	for _, info := range infos {
		path := info.dir
		if name != "" {
			path = filepath.Join(info.dir, name)
		}
		s.push(path)
		if checkDirAppeared {
			if len(infos) == 1 {
				singleAppeared = path
			} else {
				appeared = append(appeared, path)
			}
		}
	}
	if !s.closing.Load() {
		for _, dir := range readd {
			s.watchAgain(dir)
		}
	}
	if checkDirAppeared {
		if len(infos) == 1 {
			s.dirAppeared(singleAppeared, mask, name)
		} else {
			for _, path := range appeared {
				s.dirAppeared(path, mask, name)
			}
		}
	}
}

// rebuild refreshes watches and directory/WD mappings after IN_Q_OVERFLOW
// so directories created or replaced while events were dropped are not
// permanently missed.
func (s *inotify) rebuild() {
	if s.closing.Load() {
		return
	}
	type entry struct {
		dir   string
		wd    int32
		id    dirID
		hasID bool
	}
	s.mu.Lock()
	asked := maps.Clone(s.asked)
	parents := maps.Clone(s.parents)
	existing := make([]entry, 0, len(s.dirs))
	for wd, list := range s.wds {
		for _, info := range list {
			existing = append(existing, entry{dir: info.dir, wd: wd, id: info.id, hasID: info.hasID})
		}
	}
	s.mu.Unlock()

	var stale []entry
	for _, e := range existing {
		cur, curOK := statDirID(e.dir)
		if !curOK || !e.hasID || cur != e.id {
			stale = append(stale, e)
		}
	}
	if len(stale) > 0 {
		s.mu.Lock()
		for _, e := range stale {
			if s.dirs[e.dir] == e.wd {
				s.removeAlias(e.dir)
			}
		}
		s.mu.Unlock()
	}

	// Re-watch non-recursive parent directories.
	for p := range parents {
		if s.closing.Load() {
			return
		}
		s.mu.Lock()
		stillParent := s.parents[p]
		var err error
		if stillParent {
			err = s.add(p)
		}
		s.mu.Unlock()
		if err != nil {
			if s.closing.Load() || errors.Is(err, os.ErrClosed) {
				return
			}
			s.fail(err)
			return
		}
	}

	if !s.recursive {
		for d := range asked {
			if s.closing.Load() {
				return
			}
			s.mu.Lock()
			stillAsked := s.asked[d]
			var err error
			if stillAsked {
				err = s.add(d)
			}
			s.mu.Unlock()
			if err != nil {
				if s.closing.Load() || errors.Is(err, os.ErrClosed) {
					return
				}
				s.fail(err)
				return
			}
		}
		return
	}

	visited := make(map[string]bool)
	for root := range asked {
		stack := []string{root}
		for len(stack) > 0 {
			if s.closing.Load() {
				return
			}
			p := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if visited[p] {
				continue
			}
			visited[p] = true

			s.mu.Lock()
			stillAsked := s.asked[root]
			var err error
			if stillAsked {
				err = s.add(p)
			}
			s.mu.Unlock()
			if !stillAsked {
				break
			}
			if err != nil {
				if s.closing.Load() || errors.Is(err, os.ErrClosed) {
					return
				}
				s.fail(err)
				return
			}

			entries, err := os.ReadDir(p)
			if err != nil {
				continue
			}
			for _, de := range entries {
				if !de.IsDir() {
					continue
				}
				child := filepath.Join(p, de.Name())
				if s.skip != nil && s.skip(child) {
					continue
				}
				stack = append(stack, child)
			}
		}
	}
}

// movedSelf handles IN_MOVE_SELF for wd. A directory moved keeps its
// kernel watch, which follows the inode rather than the path. For any
// alias whose current directory identity (Dev, Ino) no longer matches:
//   - if another alias on wd still matches the moved inode (moved within
//     watched roots and already registered under its new path), stale
//     descendant path prefixes are updated to the new path;
//   - otherwise (moved outside watched roots), the stale watch and all
//     descendant watches below that alias are removed.
//
// Any stale alias where a replacement directory now exists is returned
// so the caller can watch it afresh. s.mu is held.
func (s *inotify) movedSelf(wd int32, infos []wdInfo) (readd []string) {
	var kept, stale []wdInfo
	for _, info := range infos {
		cur, curOK := statDirID(info.dir)
		if curOK && info.hasID && cur == info.id {
			kept = append(kept, info)
			continue
		}
		stale = append(stale, info)
		if curOK {
			readd = append(readd, info.dir)
		}
	}
	if len(stale) == 0 {
		return nil
	}
	newDir := ""
	if len(kept) > 0 {
		newDir = kept[0].dir
	}
	for _, info := range stale {
		s.removeAlias(info.dir)
		if newDir != "" {
			s.moveDescendants(info.dir, newDir)
		} else {
			s.removeDescendants(info.dir)
		}
	}
	return readd
}

// removeDescendants drops watches and mappings for every watched path
// strictly below oldDir. s.mu is held.
func (s *inotify) removeDescendants(oldDir string) {
	var desc []string
	for d := range s.dirs {
		if d != oldDir && within(oldDir, d) {
			desc = append(desc, d)
		}
	}
	for _, d := range desc {
		s.removeAlias(d)
	}
}

// moveDescendants rewrites watched paths strictly below oldDir to their
// corresponding paths below newDir, removing any whose destination falls
// outside watched roots. s.mu is held.
func (s *inotify) moveDescendants(oldDir, newDir string) {
	var desc []string
	for d := range s.dirs {
		if d != oldDir && within(oldDir, d) {
			desc = append(desc, d)
		}
	}
	for _, d := range desc {
		wd, ok := s.dirs[d]
		if !ok {
			continue
		}
		var dst string
		if oldDir == "." {
			dst = filepath.Join(newDir, d)
		} else {
			dst = filepath.Join(newDir, d[len(oldDir):])
		}
		if !s.asked[dst] && !s.below(s.asked, dst) {
			s.removeAlias(d)
			continue
		}
		var info wdInfo
		found := false
		for _, item := range s.wds[wd] {
			if item.dir == d {
				info = item
				found = true
				break
			}
		}
		delete(s.dirs, d)
		list := slices.DeleteFunc(s.wds[wd], func(item wdInfo) bool {
			return item.dir == d
		})
		if existingWD, exists := s.dirs[dst]; !exists {
			if found {
				info.dir = dst
				list = append(list, info)
			}
			s.wds[wd] = list
			s.dirs[dst] = wd
		} else if existingWD == wd {
			s.wds[wd] = list
		} else {
			if len(list) == 0 {
				delete(s.wds, wd)
				s.doRmWatch(wd)
			} else {
				s.wds[wd] = list
			}
		}
	}
}

// watchAgain watches a moved directory afresh, and, when it is under a
// recursively watched root, what reappeared below it.
func (s *inotify) watchAgain(dir string) {
	s.mu.Lock()
	rec := s.recursive && (s.asked[dir] || s.below(s.asked, dir))
	s.mu.Unlock()
	if rec {
		s.addTree(dir)
		return
	}
	s.mu.Lock()
	err := s.add(dir)
	s.mu.Unlock()
	if errors.Is(err, errWatchLimit) || errors.Is(err, errTooManyDirs) {
		s.fail(err)
	} else if err != nil && !s.closing.Load() && !errors.Is(err, os.ErrClosed) {
		s.lost()
	}
}

// dirAppeared watches a directory made or moved into a recursively
// watched directory, ignoring directories appearing in non-recursive
// parent watches.
func (s *inotify) dirAppeared(path string, mask uint32, name string) {
	if !s.recursive || mask&syscall.IN_ISDIR == 0 || mask&(syscall.IN_CREATE|syscall.IN_MOVED_TO) == 0 || name == "" {
		return
	}
	s.mu.Lock()
	want := s.asked[path] || s.below(s.asked, path)
	s.mu.Unlock()
	if !want {
		return
	}
	if s.skip == nil || !s.skip(path) {
		s.addTree(path)
	}
}

func (s *inotify) close() {
	s.closing.Store(true)
	s.f.Close()
	<-s.done
}
