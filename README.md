# fswatch

[![Go Reference](https://pkg.go.dev/badge/github.com/ironpark/fswatch.svg)](https://pkg.go.dev/github.com/ironpark/fswatch)

A file watcher for Go in which a scan is the truth and the operating
system's notifications only wake it. No cgo.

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

out := make(chan fswatch.Batch)
go func() {
	defer close(out)
	w.Run(ctx, out)
}()
for b := range out {
	for _, e := range b.Changes {
		fmt.Println(e.Op, e.Path)
	}
}
```

## How it works

What decides that a path changed is a scan: a stat of every path in the
set, compared with the last. It is indifferent to how a program saves — a
write in place, a rename over the old file, a delete followed by a create —
and an event that is late, doubled, coalesced or about some other path does
no harm, because events never decide by themselves what changed.

| Platform | What wakes the scan |
| --- | --- |
| macOS | FSEvents with file-level events, called through purego |
| Linux | inotify, one watch per directory; falls back to polling when watches run out |
| Windows | ReadDirectoryChangesW on one I/O completion port |
| elsewhere | polling |

- Changes found close together are gathered and sent as one `Batch` of
  `Create`, `Write` and `Remove` events.
- A file caught empty or still changing is looked at again before it is
  reported, so a truncate-then-write save is not seen half done.
- An `Options.Content` hook can say whether an edit changed anything that
  matters to the caller; such an edit is reported with `Event.Same` set.
- `Ignore` is a ready-made filter: editor temporary files, version control
  directories, `node_modules`, and optionally what git ignores.
- `Tree` watches a whole directory tree on notifications alone, keeping no
  path, for a caller that only needs to be woken.

The [package documentation](https://pkg.go.dev/github.com/ironpark/fswatch)
has the details.

fswatch was written for the `ggui dev` command of
[ggui](https://github.com/ironpark/ggui) and lived in that repository as
`github.com/ironpark/ggui/pkg/fswatch` up to v0.2.3.

## License

Apache-2.0. See [LICENSE](LICENSE).
