package fswatch_test

import (
	"context"
	"fmt"
	"os"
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
