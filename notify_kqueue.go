//go:build freebsd || openbsd || netbsd || dragonfly

package fswatch

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

const (
	vnodeGone = syscall.NOTE_DELETE | syscall.NOTE_RENAME | syscall.NOTE_REVOKE
	vnodeMask = vnodeGone | syscall.NOTE_WRITE | syscall.NOTE_EXTEND | syscall.NOTE_ATTRIB
)

var errTooManyDirs = errors.New("more directories than are watched")

var (
	_ source        = (*kqueueSource)(nil)
	_ treeSource    = (*kqueueSource)(nil)
	_ parentWatcher = (*kqueueSource)(nil)
)

// A directory vnode reports changes to its entries without naming them.
// Diff its listing on NOTE_WRITE. Writes to existing files only fire on
// their own vnodes, so each direct regular file also needs a descriptor.
type vnode struct {
	path string
	file *os.File
}

type vnodeDir struct {
	*vnode
	info    os.FileInfo
	entries map[string]os.FileInfo
	files   map[string]*vnode
}

type kqueueSource struct {
	queue
	kq        int
	recursive bool
	skip      func(string) bool

	mu       sync.Mutex // serializes requests and closing the writer
	writer   *os.File
	reader   *os.File
	requests chan func()
	done     chan struct{}

	// The event goroutine owns all watch registrations and these maps.
	fds     map[int]*vnode
	dirs    map[string]*vnodeDir
	asked   map[string]bool // explicit entry directories or Tree roots
	tree    bool            // loss of an explicit Tree root is fatal
	parents map[string]bool // nonrecursive Watcher parents
	maxDirs int
}

func newSource(recursive bool, skip func(string) bool) (source, error) {
	syscall.ForkLock.RLock()
	kq, err := syscall.Kqueue()
	if err == nil {
		syscall.CloseOnExec(kq)
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		return nil, fmt.Errorf("kqueue: %w", err)
	}
	r, w, err := os.Pipe()
	if err != nil {
		syscall.Close(kq)
		return nil, fmt.Errorf("kqueue wakeup: %w", err)
	}
	s := &kqueueSource{
		queue: newQueue(), kq: kq, recursive: recursive, skip: skip,
		reader: r, writer: w, requests: make(chan func(), 1), done: make(chan struct{}),
		fds: make(map[int]*vnode), dirs: make(map[string]*vnodeDir),
	}
	if err := s.register(int(r.Fd()), syscall.EVFILT_READ, 0); err != nil {
		r.Close()
		w.Close()
		syscall.Close(kq)
		return nil, fmt.Errorf("kqueue wakeup: %w", err)
	}
	go s.read()
	return s, nil
}

func (s *kqueueSource) register(fd, filter int, notes uint32) error {
	var change [1]syscall.Kevent_t
	syscall.SetKevent(&change[0], fd, filter, syscall.EV_ADD|syscall.EV_CLEAR)
	change[0].Fflags = notes
	for {
		_, err := syscall.Kevent(s.kq, change[:], nil, nil)
		if err != syscall.EINTR {
			return err
		}
	}
}

func (s *kqueueSource) close() {
	s.mu.Lock()
	if s.writer != nil {
		s.writer.Close() // EOF wakes an idle kevent
		s.writer = nil
	}
	s.mu.Unlock()
	<-s.done
}

func (s *kqueueSource) watch(dirs []string) error {
	return s.watchWithParents(dirs, nil)
}

func (s *kqueueSource) watchWithParents(dirs, parents []string) error {
	return s.configure(dirs, parents, 0, false)
}

func (s *kqueueSource) watchTrees(roots []string, maxDirs int) error {
	return s.configure(roots, nil, maxDirs, true)
}

func (s *kqueueSource) configure(dirs, parents []string, maxDirs int, tree bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.writer == nil {
		return os.ErrClosed
	}
	result := make(chan error, 1)
	select {
	case <-s.done:
		return os.ErrClosed
	case s.requests <- func() { result <- s.replace(dirs, parents, maxDirs, tree) }:
	}
	if _, err := s.writer.Write([]byte{1}); err != nil {
		return err
	}
	select {
	case err := <-result:
		return err
	case <-s.done:
		return os.ErrClosed
	}
}

// Stage the directory set, reusing live descriptors. Only publish it after
// every explicit root and the directory budget have been checked.
func (s *kqueueSource) replace(dirs, parents []string, maxDirs int, tree bool) error {
	next := make(map[string]*vnodeDir)
	asked := make(map[string]bool)
	onlyParents := make(map[string]bool)
	add := func(paths []string, parent bool) error {
		for _, path := range paths {
			if path == "" {
				continue
			}
			path = filepath.Clean(path)
			if parent {
				if asked[path] {
					continue
				}
				onlyParents[path] = true
			} else {
				asked[path] = true
			}
			info, err := os.Stat(path) // follow explicit directory symlinks
			if err == nil && !info.IsDir() {
				err = syscall.ENOTDIR
			}
			if err == nil {
				err = s.addDir(next, path, info, !parent && (tree || s.recursive), true, maxDirs)
			}
			if err != nil && (tree || !vnodeMissing(err)) {
				return fmt.Errorf("kqueue watch %s: %w", path, err)
			}
		}
		return nil
	}
	err := add(dirs, false)
	if err == nil {
		err = add(parents, true)
	}
	if err != nil {
		s.releaseExcept(next, s.dirs)
		return err
	}
	s.releaseExcept(s.dirs, next)
	s.dirs, s.parents, s.maxDirs = next, onlyParents, maxDirs
	s.asked, s.tree = asked, tree
	return nil
}

func (s *kqueueSource) releaseExcept(from, keep map[string]*vnodeDir) {
	for path, d := range from {
		if keep[path] != d {
			s.closeDir(d)
		}
	}
}

func vnodeMissing(err error) bool {
	return errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ENOTDIR) || errors.Is(err, syscall.ELOOP)
}

func (s *kqueueSource) open(path string, flags int, expected os.FileInfo) (*vnode, error) {
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_CLOEXEC|flags, 0)
	if err != nil {
		return nil, &os.PathError{Op: "kqueue open", Path: path, Err: err}
	}
	f := os.NewFile(uintptr(fd), path)
	actual, err := f.Stat()
	if err == nil && !os.SameFile(expected, actual) {
		err = syscall.ENOENT // the entry we meant to watch is gone
	}
	if err == nil {
		err = s.register(fd, syscall.EVFILT_VNODE, vnodeMask)
	}
	if err != nil {
		f.Close()
		return nil, &os.PathError{Op: "kevent", Path: path, Err: err}
	}
	n := &vnode{path: path, file: f}
	s.fds[fd] = n
	return n, nil
}

func (s *kqueueSource) closeNode(n *vnode) {
	delete(s.fds, int(n.file.Fd()))
	n.file.Close() // also removes the knote
}

func (s *kqueueSource) closeDir(d *vnodeDir) {
	for _, f := range d.files {
		s.closeNode(f)
	}
	s.closeNode(d.vnode)
}

func (s *kqueueSource) addDir(next map[string]*vnodeDir, path string, info os.FileInfo, recursive, explicit bool, maxDirs int) error {
	if next[path] != nil {
		return nil
	}
	if maxDirs > 0 && len(next) >= maxDirs {
		return fmt.Errorf("%s: %w (%d)", path, errTooManyDirs, maxDirs)
	}
	d := s.dirs[path]
	if d == nil || !os.SameFile(info, d.info) {
		flags := syscall.O_DIRECTORY
		if !explicit {
			flags |= syscall.O_NOFOLLOW
		}
		n, err := s.open(path, flags, info)
		if err != nil {
			return err
		}
		d = &vnodeDir{vnode: n, info: info, files: make(map[string]*vnode)}
		if _, err := s.refresh(d); err != nil {
			s.closeDir(d)
			return err
		}
	}
	next[path] = d
	if recursive {
		return s.addChildren(next, d, maxDirs)
	}
	return nil
}

func (s *kqueueSource) addChildren(next map[string]*vnodeDir, d *vnodeDir, maxDirs int) error {
	for name, info := range d.entries {
		if !info.IsDir() {
			continue
		}
		child := filepath.Join(d.path, name)
		if next[child] != nil || s.skip != nil && s.skip(child) {
			continue
		}
		if err := s.addDir(next, child, info, true, false, maxDirs); err != nil && !vnodeMissing(err) {
			return err
		}
	}
	return nil
}

// Read after registering the directory so concurrent changes schedule
// another pass. An atomic rename over the same name changes its identity.
func (s *kqueueSource) refresh(d *vnodeDir) ([]string, error) {
	entries, err := os.ReadDir(d.path)
	if err != nil {
		return nil, err
	}
	current := make(map[string]os.FileInfo, len(entries))
	var changed []string
	for _, e := range entries {
		info, err := e.Info()
		if vnodeMissing(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		name := e.Name()
		current[name] = info
		if old := d.entries[name]; old != nil && os.SameFile(old, info) {
			continue
		}
		path := filepath.Join(d.path, name)
		changed = append(changed, path)
		if f := d.files[name]; f != nil {
			s.closeNode(f)
			delete(d.files, name)
		}
		if info.Mode().IsRegular() {
			// A FIFO swapped in during the listing must never block open.
			f, err := s.open(path, syscall.O_NONBLOCK|syscall.O_NOFOLLOW, info)
			if vnodeMissing(err) {
				delete(current, name)
				continue
			}
			if err != nil {
				return nil, err
			}
			d.files[name] = f
		}
	}
	for name := range d.entries {
		if current[name] == nil {
			changed = append(changed, filepath.Join(d.path, name))
			if f := d.files[name]; f != nil {
				s.closeNode(f)
				delete(d.files, name)
			}
		}
	}
	d.entries = current
	return changed, nil
}

func (s *kqueueSource) dropTree(path string) error {
	if s.tree {
		for root := range s.asked {
			if within(path, root) {
				return fmt.Errorf("kqueue: watched root %s was removed, renamed or revoked", root)
			}
		}
	}
	for p, d := range s.dirs {
		if within(path, p) {
			s.closeDir(d)
			delete(s.dirs, p)
		}
	}
	return nil
}

func (s *kqueueSource) directoryChanged(d *vnodeDir) error {
	old := d.entries
	changed, err := s.refresh(d)
	if err != nil {
		return err
	}
	for name, info := range old {
		if !info.IsDir() {
			continue
		}
		path := filepath.Join(d.path, name)
		if child := s.dirs[path]; child != nil && !os.SameFile(child.info, d.entries[name]) {
			if err := s.dropTree(path); err != nil {
				return err
			}
		}
	}
	if (s.recursive || s.tree) && !s.parents[d.path] {
		if err := s.addChildren(s.dirs, d, s.maxDirs); err != nil {
			return err
		}
	}
	// Reattach an explicitly requested directory replaced under a
	// parent-only watch even if Watcher's set of paths stayed identical.
	for _, path := range changed {
		if s.tree || !(s.asked[path] || s.parents[path]) || s.dirs[path] != nil {
			continue
		}
		info, err := os.Stat(path)
		if err == nil && info.IsDir() {
			err = s.addDir(s.dirs, path, info, s.recursive && !s.parents[path], true, s.maxDirs)
		}
		if err != nil && !vnodeMissing(err) {
			return err
		}
	}
	if len(changed) == 0 {
		// An entry may already have disappeared again before ReadDir.
		changed = append(changed, d.path)
	}
	s.pushBatch(changed)
	return nil
}

func (s *kqueueSource) read() {
	defer close(s.done)
	defer syscall.Close(s.kq)
	defer s.reader.Close()
	defer func() {
		s.releaseExcept(s.dirs, nil)
		s.dirs = nil
	}()

	var events [128]syscall.Kevent_t
	var nodes [len(events)]*vnode
	for {
		n, err := syscall.Kevent(s.kq, nil, events[:], nil)
		if err == syscall.EINTR {
			continue
		}
		if err != nil {
			s.fail(fmt.Errorf("kevent: %w", err))
			return
		}
		// Resolve the whole batch first: refresh/replace may reuse an fd
		// while a later event in this batch still names its old vnode.
		for i := range n {
			nodes[i] = s.fds[int(events[i].Ident)]
		}
		for i, ev := range events[:n] {
			if ev.Filter == syscall.EVFILT_READ {
				if ev.Flags&syscall.EV_EOF != 0 {
					return
				}
				var b [1]byte
				if _, err := s.reader.Read(b[:]); err != nil {
					s.fail(err)
					return
				}
				(<-s.requests)()
				continue
			}
			node := nodes[i]
			if node == nil || s.fds[int(ev.Ident)] != node {
				continue
			}
			if ev.Flags&syscall.EV_ERROR != 0 {
				s.fail(fmt.Errorf("kevent %s: %w", node.path, syscall.Errno(ev.Data)))
				return
			}
			d := s.dirs[node.path]
			switch {
			case d == nil || d.vnode != node:
				s.push(node.path)
			case ev.Fflags&vnodeGone != 0:
				// A rename out and back may coalesce into one note, after
				// the parent has already observed the original directory.
				if ev.Fflags&vnodeGone == syscall.NOTE_RENAME && !(s.tree && s.asked[d.path]) {
					if info, statErr := os.Stat(d.path); statErr == nil && os.SameFile(info, d.info) {
						err = s.directoryChanged(d)
						break
					}
				}
				err = s.dropTree(d.path)
				s.push(d.path)
			case ev.Fflags&syscall.NOTE_WRITE != 0:
				err = s.directoryChanged(d)
				if vnodeMissing(err) {
					err = s.dropTree(d.path)
					s.push(d.path)
				}
			default:
				s.push(d.path)
			}
			if err != nil {
				s.fail(err)
				return
			}
		}
	}
}
