// Package admission is the service's backpressure. It decides whether a new
// upload or an urgent event may come in now, and refuses it, with a time to
// come back, while too many uploads are in progress, while more of what
// arrived waits for the archive and the index than the service allows, or
// while the disk is nearly full.
//
// A node that is refused keeps its data, within its own quota, and offers it
// again when asked: a refusal moves the wait from the service to the nodes,
// it loses nothing. An upload already admitted always finishes, so no work
// is thrown away.
package admission

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// Options configure a Gate. A zero limit is no limit.
type Options struct {
	// MaxUploads is how many uploads may be in progress at once. Each holds
	// an open file and the transport's buffers.
	MaxUploads int

	// MaxBacklog is how many bytes may wait for the archive and the index.
	// At it the gate closes, and it opens again under three quarters of it,
	// so that it does not flap on every file. Without a limit the archive
	// absorbs what the index cannot take yet, until MinFree.
	MaxBacklog int64

	// MinFree is how many bytes the data directory's disk keeps free. Under
	// it the gate closes, for urgent events too; it opens again over a
	// quarter more.
	MinFree int64

	// RetryAfter is how long a refused sender is asked to wait. Default 5 s.
	RetryAfter time.Duration

	// Every is how often the backlog and the disk are measured. Default 1 s.
	Every time.Duration
}

// Load is what the gate measures.
type Load struct {
	Backlog int64 // bytes waiting for the archive or the index
	Free    int64 // free bytes on the data directory's disk; negative: unknown
}

// Reasons a gate gives for a refusal.
const (
	ReasonDisk    = "disk nearly full"
	ReasonBacklog = "too much waiting for the archive and the index"
	ReasonUploads = "too many uploads in progress"
)

// Gate is safe for concurrent use.
type Gate struct {
	opts    Options
	measure func() Load

	mu        sync.Mutex
	full, low bool // over MaxBacklog; under MinFree
	last      Load

	Stats Stats
}

// Stats counts the refusals, by reason.
type Stats struct {
	Disk, Backlog, Uploads atomic.Int64 // uploads refused
	Events                 atomic.Int64 // urgent events refused
}

// New returns a gate that measures with measure. The gate is open until the
// first measurement, which Run takes at once.
func New(opts Options, measure func() Load) *Gate {
	if opts.RetryAfter <= 0 {
		opts.RetryAfter = 5 * time.Second
	}
	if opts.Every <= 0 {
		opts.Every = time.Second
	}
	return &Gate{opts: opts, measure: measure, last: Load{Free: -1}}
}

// Run measures every Every until ctx ends.
func (g *Gate) Run(ctx context.Context) {
	t := time.NewTicker(g.opts.Every)
	defer t.Stop()
	for {
		g.Update(g.measure())
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Update takes a measurement.
func (g *Gate) Update(l Load) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.last = l
	if m := g.opts.MaxBacklog; m > 0 {
		if g.full {
			g.full = l.Backlog > m/4*3
		} else {
			g.full = l.Backlog >= m
		}
	}
	if m := g.opts.MinFree; m > 0 && l.Free >= 0 {
		if g.low {
			g.low = l.Free < m+m/4
		} else {
			g.low = l.Free < m
		}
	}
}

// Upload says whether a new upload may begin while inProgress others are in
// progress; when not, why, and how long the sender should wait.
func (g *Gate) Upload(inProgress int) (ok bool, reason string, retryAfter time.Duration) {
	g.mu.Lock()
	low, full := g.low, g.full
	g.mu.Unlock()
	switch {
	case low:
		g.Stats.Disk.Add(1)
		return false, ReasonDisk, g.opts.RetryAfter
	case full:
		g.Stats.Backlog.Add(1)
		return false, ReasonBacklog, g.opts.RetryAfter
	case g.opts.MaxUploads > 0 && inProgress >= g.opts.MaxUploads:
		g.Stats.Uploads.Add(1)
		// A slot frees as soon as an upload ends: come back sooner.
		return false, ReasonUploads, max(g.opts.RetryAfter/5, time.Second)
	}
	return true, "", 0
}

// Event says whether an urgent event may come in. An event is small and is
// what an operator wants to see first, so only a nearly full disk refuses
// one.
func (g *Gate) Event() (ok bool, reason string, retryAfter time.Duration) {
	g.mu.Lock()
	low := g.low
	g.mu.Unlock()
	if low {
		g.Stats.Events.Add(1)
		return false, ReasonDisk, g.opts.RetryAfter
	}
	return true, "", 0
}

// Closed reports whether new uploads are refused whatever their number, and
// the last measurement.
func (g *Gate) Closed() (bool, Load) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.full || g.low, g.last
}

// Sizes remembers the sizes of files that do not change once written, such as
// the archive's: measuring the backlog then costs a stat per new file, not
// per file per measurement.
type Sizes struct {
	root  string
	sizes map[string]int64
}

// NewSizes measures files under root.
func NewSizes(root string) *Sizes { return &Sizes{root: root, sizes: map[string]int64{}} }

// Total is the bytes of the files, by their path relative to root. A file that
// cannot be read counts nothing. Files no longer listed are forgotten.
func (s *Sizes) Total(files []string) int64 {
	var total int64
	seen := make(map[string]int64, len(files))
	for _, f := range files {
		n, ok := s.sizes[f]
		if !ok {
			if fi, err := os.Stat(filepath.Join(s.root, filepath.FromSlash(f))); err == nil {
				n = fi.Size()
			}
		}
		seen[f] = n
		total += n
	}
	s.sizes = seen
	return total
}
