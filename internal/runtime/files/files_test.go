package files

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/c12s/cosmicdust/pkg/cosmicdust"
)

func TestParsePattern(t *testing.T) {
	for in, want := range map[string]Pattern{
		"/var/log/vm/*.log=edge": {Glob: "/var/log/vm/*.log", App: "edge"},
		" /var/log/a.log ":       {Glob: "/var/log/a.log"},
		"/x/[ab].log = web":      {Glob: "/x/[ab].log", App: "web"},
	} {
		if p, err := ParsePattern(in); err != nil || p != want {
			t.Errorf("%q: %+v %v", in, p, err)
		}
	}
	for _, bad := range []string{"logs/*.log", "", "/x/[.log"} {
		if _, err := ParsePattern(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	if _, err := New(Options{}); err == nil {
		t.Error("New without a pattern")
	}
}

func touch(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("x\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

// A listing has every regular file a pattern matches, once, with the first
// pattern's application, and leaves out what a rotation names and what is no
// file.
func TestList(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"a.log", "b.log", "a.log.1", "a.log.2.gz", "b.log.20261218-093000", "x.txt",
		"vm/console.log"} {
		touch(t, filepath.Join(dir, name))
	}
	if err := os.Mkdir(filepath.Join(dir, "dir.log"), 0o755); err != nil {
		t.Fatal(err)
	}
	s, err := New(Options{Patterns: []Pattern{
		{Glob: filepath.Join(dir, "*.log*"), App: "web"},
		{Glob: filepath.Join(dir, "b.log"), App: "other"},
		{Glob: filepath.Join(dir, "vm", "*.log")},
	}})
	if err != nil {
		t.Fatal(err)
	}
	l, err := s.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, cs := range l.Containers {
		got = append(got, cs.Name+"="+cs.App)
		if cs.ID != ID(cs.Name) || cs.LogPath != cs.Name || cs.LogFormat != cosmicdust.LogFormatRaw ||
			cs.Runtime != cosmicdust.RuntimeFile || cs.State != cosmicdust.StateRunning || !cs.StartedAt.IsZero() {
			t.Errorf("%+v", cs)
		}
	}
	want := []string{filepath.Join(dir, "a.log") + "=web", filepath.Join(dir, "b.log") + "=web",
		filepath.Join(dir, "vm", "console.log") + "=console"}
	if !slices.Equal(got, want) {
		t.Fatalf("listed %v, want %v", got, want)
	}

	// Describe answers from the last listing; a file gone from the next one
	// is unknown.
	a := l.Containers[0]
	if cs, err := s.Describe(context.Background(), a.ID); err != nil || cs.LogPath != a.LogPath {
		t.Fatalf("describe %+v %v", cs, err)
	}
	if err := os.Remove(a.LogPath); err != nil {
		t.Fatal(err)
	}
	if l, _ = s.List(context.Background()); len(l.Containers) != 2 {
		t.Fatalf("after a removal %d listed", len(l.Containers))
	}
	if _, err := s.Describe(context.Background(), a.ID); err == nil {
		t.Fatal("a removed file is still described")
	}
}

func TestRotatedNames(t *testing.T) {
	for name, want := range map[string]bool{
		"app.log": false, "app.log.1": true, "app.log.12": true, "app.log.3.gz": true, "app.gz": true,
		"app.log.20261218-093000": true, "app": false, ".1": false, "console": false, "v1.2.log": false,
	} {
		if rotated(name) != want {
			t.Errorf("rotated(%q) = %v", name, !want)
		}
	}
	if ID("/a") == ID("/b") || len(ID("/a")) != 64 {
		t.Error("ID")
	}
	for path, want := range map[string]string{"/var/log/edge.log": "edge", "/var/log/console": "console",
		"/var/log/.hidden": ".hidden"} {
		if got := DefaultApp(path); got != want {
			t.Errorf("DefaultApp(%q) = %q, want %q", path, got, want)
		}
	}
}

// Watch sends the mark that has the tracker list the files, then waits for
// the end.
func TestWatch(t *testing.T) {
	s, err := New(Options{Patterns: []Pattern{{Glob: "/nonexistent/*.log"}}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan cosmicdust.Event, 1)
	done := make(chan error, 1)
	go func() { done <- s.Watch(ctx, out) }()
	select {
	case ev := <-out:
		if ev.Kind != cosmicdust.KindResync || ev.Runtime != cosmicdust.RuntimeFile {
			t.Fatalf("%+v", ev)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no resync mark")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
