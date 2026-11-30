package fswatch

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestFSEventsGiven(t *testing.T) {
	s := &fsevents{
		real: [][2]string{
			{"/private/tmp/proj/src", "src"},
			{"/private/tmp/proj", "."},
			{"/private/tmp/sub", "/link-sub"},
			{"/private/tmp", "/link-tmp"},
			{"/", "/link-root"},
		},
	}
	cases := []struct {
		in   string
		want []string
	}{
		{
			"/private/tmp/proj/src/a.go",
			[]string{"src/a.go", "/link-tmp/proj/src/a.go", "/link-root/private/tmp/proj/src/a.go"},
		},
		{
			"/private/tmp/proj/b.go",
			[]string{"b.go", "/link-tmp/proj/b.go", "/link-root/private/tmp/proj/b.go"},
		},
		{
			"/private/tmp/proj",
			[]string{".", "/link-tmp/proj", "/link-root/private/tmp/proj"},
		},
		{
			"/private/tmp/sub/a.go",
			[]string{"/link-sub/a.go", "/link-tmp/sub/a.go", "/link-root/private/tmp/sub/a.go"},
		},
		{
			"/private/tmp/b.go",
			[]string{"/link-tmp/b.go", "/link-root/private/tmp/b.go"},
		},
		{"/foo/bar", []string{"/link-root/foo/bar"}},
		{"/", []string{"/link-root"}},
	}
	for _, tc := range cases {
		if got := s.given(tc.in); !slices.Equal(got, tc.want) {
			t.Errorf("given(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestFSEventsGivenMultiAlias(t *testing.T) {
	s := &fsevents{
		real: [][2]string{
			{"/private/tmp/shared", "/alias-a"},
			{"/private/tmp/shared", "/alias-b"},
			{"/private/tmp/shared", "/private/tmp/shared"},
		},
	}
	got := s.given("/private/tmp/shared/sub/a.go")
	want := []string{
		"/alias-a/sub/a.go",
		"/alias-b/sub/a.go",
		"/private/tmp/shared/sub/a.go",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("given multi-alias = %v, want %v", got, want)
	}

	// Unmatched path is returned unchanged.
	if got := s.given("/other/file.go"); !slices.Equal(got, []string{"/other/file.go"}) {
		t.Fatalf("given unmatched = %v, want [/other/file.go]", got)
	}
}

func TestEvalExistingSymlinks(t *testing.T) {
	base := t.TempDir()
	realDir := filepath.Join(base, "real")
	mkdir(t, realDir)
	linkDir := filepath.Join(base, "link")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatal(err)
	}
	wantReal, err := filepath.EvalSymlinks(realDir)
	if err != nil {
		t.Fatal(err)
	}

	// Existing symlink resolves to its canonical target.
	if got := evalExistingSymlinks(linkDir); got != wantReal {
		t.Errorf("evalExistingSymlinks(link) = %q, want %q", got, wantReal)
	}

	// Non-existent child and nested descendants resolve through the
	// symlinked ancestor and keep the missing suffix.
	missing := filepath.Join(linkDir, "future", "nested", "dir")
	wantMissing := filepath.Join(wantReal, "future", "nested", "dir")
	if got := evalExistingSymlinks(missing); got != wantMissing {
		t.Errorf("evalExistingSymlinks(missing) = %q, want %q", got, wantMissing)
	}
}
