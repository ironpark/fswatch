package fswatch

import (
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestTreeBatchNamesEachPathAndDropsThemWhenLost(t *testing.T) {
	work := filepath.FromSlash("/work")
	src := newFakeSource()
	tree := NewTree(TreeOptions{Settle: -1})
	tree.newSource = func(bool, func(string) bool) (source, error) { return src, nil }
	tree.Add(work)
	out := runTree(t, tree)
	<-src.dirs

	a := filepath.Join(work, "a.md")
	b := filepath.Join(work, "sub", "b.md")
	src.pushBatch([]string{a, b})
	select {
	case got := <-out:
		want := []string{a, b}
		slices.Sort(want)
		if got.Lost || !slices.Equal(got.Dirs, []string{work}) || !slices.Equal(got.Paths, want) {
			t.Fatalf("batch = %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no batch")
	}

	src.lost()
	select {
	case got := <-out:
		if !got.Lost || len(got.Paths) != 0 || !slices.Equal(got.Dirs, []string{work}) {
			t.Fatalf("lost batch = %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no lost batch")
	}
}
