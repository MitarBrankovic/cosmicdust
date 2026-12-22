package admission

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// The backlog limit closes the gate at the limit and opens it again only under
// three quarters of it; the disk limit under MinFree and over a quarter more.
func TestHysteresis(t *testing.T) {
	g := New(Options{MaxBacklog: 1000, MinFree: 400, RetryAfter: 3 * time.Second}, nil)
	steps := []struct {
		load    Load
		ok      bool
		reason  string
		comment string
	}{
		{Load{Backlog: 999, Free: 1000}, true, "", "under both limits"},
		{Load{Backlog: 1000, Free: 1000}, false, ReasonBacklog, "at the backlog limit"},
		{Load{Backlog: 800, Free: 1000}, false, ReasonBacklog, "under the limit, over three quarters"},
		{Load{Backlog: 750, Free: 1000}, true, "", "three quarters"},
		{Load{Backlog: 0, Free: 399}, false, ReasonDisk, "under the free minimum"},
		{Load{Backlog: 2000, Free: 450}, false, ReasonDisk, "the disk goes first"},
		{Load{Backlog: 0, Free: 499}, false, ReasonDisk, "over the minimum, under a quarter more"},
		{Load{Backlog: 0, Free: 500}, true, "", "a quarter more"},
		{Load{Backlog: 0, Free: -1}, true, "", "the disk unknown"},
	}
	for _, s := range steps {
		g.Update(s.load)
		ok, reason, after := g.Upload(0)
		if ok != s.ok || reason != s.reason {
			t.Fatalf("%s (%+v): ok %v %q, want %v %q", s.comment, s.load, ok, reason, s.ok, s.reason)
		}
		if !ok && after != 3*time.Second {
			t.Fatalf("%s: retry after %v", s.comment, after)
		}
		if closed, l := g.Closed(); closed == ok || l != s.load {
			t.Fatalf("%s: Closed %v %+v", s.comment, closed, l)
		}
	}
	if g.Stats.Backlog.Load() != 2 || g.Stats.Disk.Load() != 3 {
		t.Fatalf("refused for the backlog %d, for the disk %d", g.Stats.Backlog.Load(), g.Stats.Disk.Load())
	}
}

// The number of uploads is checked per upload; a slot frees soon, so the
// sender is asked back sooner.
func TestUploadLimit(t *testing.T) {
	g := New(Options{MaxUploads: 2, RetryAfter: 10 * time.Second}, nil)
	if ok, _, _ := g.Upload(1); !ok {
		t.Fatal("refused under the limit")
	}
	ok, reason, after := g.Upload(2)
	if ok || reason != ReasonUploads || after != 2*time.Second {
		t.Fatalf("at the limit: %v %q %v", ok, reason, after)
	}
	if closed, _ := g.Closed(); closed {
		t.Fatal("the upload limit closed the gate for everyone")
	}
}

// Only a nearly full disk refuses an urgent event; zero limits refuse nothing.
func TestEventsAndNoLimits(t *testing.T) {
	g := New(Options{MaxBacklog: 10, MinFree: 10}, nil)
	g.Update(Load{Backlog: 100, Free: 100})
	if ok, _, _ := g.Event(); !ok {
		t.Fatal("the backlog refused an urgent event")
	}
	g.Update(Load{Backlog: 0, Free: 1})
	if ok, reason, after := g.Event(); ok || reason != ReasonDisk || after != 5*time.Second {
		t.Fatalf("a full disk took an event: %v %q %v", ok, reason, after)
	}
	open := New(Options{}, nil)
	open.Update(Load{Backlog: 1 << 40, Free: 0})
	if ok, _, _ := open.Upload(1 << 20); !ok {
		t.Fatal("a gate without limits refused")
	}
}

// Sizes measures each file once and forgets those no longer listed.
func TestSizes(t *testing.T) {
	root := t.TempDir()
	write := func(name string, n int) {
		t.Helper()
		p := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, make([]byte, n), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("logs/app=a/f1", 100)
	write("logs/app=b/f2", 50)
	s := NewSizes(root)
	if got := s.Total([]string{"logs/app=a/f1", "logs/app=b/f2", "logs/missing"}); got != 150 {
		t.Fatalf("total %d", got)
	}
	write("logs/app=a/f1", 1000) // archive files do not change: the size remembered stands
	if got := s.Total([]string{"logs/app=a/f1"}); got != 100 {
		t.Fatalf("total %d, want the remembered 100", got)
	}
	if len(s.sizes) != 1 {
		t.Fatalf("remembers %d files", len(s.sizes))
	}
}

func TestFreeBytes(t *testing.T) {
	if n := FreeBytes(t.TempDir()); n == 0 {
		t.Fatalf("free %d", n)
	}
	if n := FreeBytes(filepath.Join(t.TempDir(), "missing")); n != -1 {
		t.Fatalf("free of a missing directory %d", n)
	}
}
