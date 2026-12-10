# fswatch

[![Go Reference](https://pkg.go.dev/badge/github.com/ironpark/fswatch.svg)](https://pkg.go.dev/github.com/ironpark/fswatch)

A file watcher for Go 1.25 and later. Works with cgo disabled.

```sh
go get github.com/ironpark/fswatch
```

```go
ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
defer stop()

w := fswatch.New(fswatch.Options{
	Recursive: true,
	Ignore:    fswatch.DefaultIgnore(),
})
w.Add(".")

for b := range w.Batches(ctx) {
	for _, e := range b.Changes {
		fmt.Println(e.Op, e.Path)
	}
}
```

## Choosing a watcher

Use **`Watcher`** when you need to know which paths changed. It compares file
metadata across scans and reports `Create`, `Write` and `Remove`. Notifications
wake the scan. Periodic safety scans catch missed notifications, and polling
takes over when notifications are unavailable.

Use **`Tree`** when your application already discovers changes itself, for
example by running `git status`. It reports which watched roots need a
refresh and keeps no per-file state. If the OS drops events, `TreeBatch.Lost`
is set and the batch includes every root. If watches are unavailable,
`Tree.Run` returns an error matching `fswatch.ErrUnwatched` so the caller
can poll.

## Watching files in v0.5

- Range over `w.Batches(ctx)` (or `batches, errFn := tree.Batches(ctx)`) to
  receive changes sorted by path, each path once per batch. Breaking out of
  the loop stops the watcher cleanly.
- `DefaultIgnore()` skips editor backups, version control directories and
  `node_modules`. Use `NewIgnore(IgnoreOptions{Defaults: true, Git: true})`
  to also apply Git's ignore rules (reusing a resident `git check-ignore`
  process per work tree; call `ig.Close()` when done to stop it early). Both
  watchers reload the rules when a watched `.gitignore` changes.
- Set `Options.Content.Match` to select files and `Content.Sum` to fingerprint
  the bytes that matter. A write with the same fingerprint sets `Event.Same`.
  A positive `Content.MaxSize` caps the file size in bytes for this comparison.
  Larger files still report writes with `Same` false.
- Call `w.Sync(ctx)` before acting on files to scan now and collect pending
  changes. It also works without a running watcher.
- Read `w.Stats()` for the current mode, root and path counts, last scan
  duration and the error that triggered a fallback to polling.
- Zero durations select defaults. Set `Settle`, `Steady` or `Sweep` to
  `fswatch.Disabled` to turn off batching delays, rechecks of empty or
  changing files, or periodic safety scans, respectively.

## Platform backends

| Platform | Watcher | Tree |
| --- | --- | --- |
| macOS | FSEvents via purego | FSEvents subtree watches |
| Linux | inotify, one watch per directory | inotify, bounded by `TreeOptions.MaxDirs` |
| Windows | ReadDirectoryChangesW on an I/O completion port | ReadDirectoryChangesW subtree watches |
| FreeBSD, OpenBSD, NetBSD, DragonFlyBSD | kqueue (`EVFILT_VNODE` on directories and direct files; falls back to polling on fd exhaustion) | kqueue, bounded by `TreeOptions.MaxDirs` and open fd limits |
| `js/wasm`, `wasip1/wasm` | Polling | `ErrUnwatched` |
| Other platforms without native notifications | Polling | `ErrUnwatched` |

See the [package documentation](https://pkg.go.dev/github.com/ironpark/fswatch).

fswatch was written for the `ggui dev` command of
[ggui](https://github.com/ironpark/ggui) and lived in that repository as
`github.com/ironpark/ggui/pkg/fswatch` up to v0.2.3.

## License

Apache-2.0. See [LICENSE](LICENSE).
