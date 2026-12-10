package fswatch_test

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"time"

	"github.com/ironpark/fswatch"
)

// Watch a directory tree, leaving out editor temporary files, version
// control and node_modules, and print each batch of changes.
func Example() {
	dir, err := os.MkdirTemp("", "fswatch-example")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer os.RemoveAll(dir)

	w := fswatch.New(fswatch.Options{
		Recursive: true,
		Ignore:    fswatch.DefaultIgnore(),
	})
	w.Add(dir)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out := make(chan fswatch.Batch)
	ready := w.Ready()
	go func() {
		defer close(out)
		w.Run(ctx, out)
	}()
	select {
	case <-ready:
	case <-ctx.Done():
		return
	}

	if err := os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("hello"), 0o644); err != nil {
		fmt.Println(err)
		return
	}
	if err := os.WriteFile(filepath.Join(dir, "notes.txt~"), []byte("backup"), 0o644); err != nil {
		fmt.Println(err)
		return
	}

	b := <-out
	for _, e := range b.Changes {
		fmt.Println(e.Op, filepath.Base(e.Path))
	}
	cancel()
	for range out {
	}
	// Output:
	// create notes.txt
}

// Stop watching after the first batch.
func ExampleWatcher_Batches() {
	dir, err := os.MkdirTemp("", "fswatch-batches")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	path := filepath.Join(dir, "notes.txt")
	w := fswatch.New(fswatch.Options{})
	w.Add(path)
	if err := os.WriteFile(path, []byte("hello"), 0o644); err != nil {
		panic(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for batch := range w.Batches(ctx) {
		for _, event := range batch.Changes {
			fmt.Println(event.Op, filepath.Base(event.Path))
		}
		break
	}
	// Output:
	// create notes.txt
}

// Add project-specific patterns to the default ignore rules.
func ExampleNewIgnore() {
	ignore, err := fswatch.NewIgnore(fswatch.IgnoreOptions{
		Defaults: true,
		Patterns: []string{"*.log"},
	})
	if err != nil {
		panic(err)
	}
	for _, name := range []string{"notes.txt~", "build.log", "main.go"} {
		fmt.Println(name, ignore.Ignore(name, false))
	}
	// Output:
	// notes.txt~ true
	// build.log true
	// main.go false
}

// Watch until interrupted and print the roots that need refreshing.
func ExampleTree() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	tree := fswatch.NewTree(fswatch.TreeOptions{Ignore: fswatch.DefaultIgnore()})
	tree.Add(".")
	out := make(chan fswatch.TreeBatch)
	go func() {
		defer close(out)
		if err := tree.Run(ctx, out); err != nil {
			fmt.Fprintln(os.Stderr, err)
		}
	}()
	for batch := range out {
		for _, root := range batch.Dirs {
			fmt.Println(root)
		}
	}
}
