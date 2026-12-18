// Package files follows plain log files as if each were a container: a
// program that runs outside any container runtime, the console of a virtual
// machine or a unikernel, an extractor that writes what it gathered as lines
// to a file. Every file a pattern matches is a container of runtime "file"
// that runs while the file exists. Its log is the file itself, read one line
// per message (format "raw") by the same reader as a container's log: across
// rotations by renaming, after a truncation, resuming to the byte, every line
// stored once.
//
// Files send no events. The tracker lists the patterns again every reconcile
// period, and a file that appeared or went away since becomes an inferred
// start or removal.
package files

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/c12s/cosmicdust/pkg/cosmicdust"
)

// Pattern names files to follow.
type Pattern struct {
	// Glob is an absolute path, with *, ? and [...] as in filepath.Match.
	Glob string

	// App is the application of the files' lines, for retention on the
	// control plane. Empty: the file's name without its extension.
	App string
}

// ParsePattern reads "<glob>[=<app>]".
func ParsePattern(s string) (Pattern, error) {
	glob, app, _ := strings.Cut(strings.TrimSpace(s), "=")
	p := Pattern{Glob: strings.TrimSpace(glob), App: strings.TrimSpace(app)}
	return p, p.check()
}

func (p Pattern) check() error {
	if !filepath.IsAbs(p.Glob) {
		return fmt.Errorf("files: %q is not an absolute path", p.Glob)
	}
	if _, err := filepath.Match(p.Glob, ""); err != nil {
		return fmt.Errorf("files: %q: %w", p.Glob, err)
	}
	return nil
}

// Options configure a Source.
type Options struct {
	Patterns []Pattern
	Logger   *slog.Logger
}

// Source is a cosmicdust.EventSource over files.
type Source struct {
	opts Options
	now  func() time.Time

	mu   sync.Mutex
	last map[string]cosmicdust.ContainerState // by ID, as of the last listing
}

var _ cosmicdust.EventSource = (*Source)(nil)

// New checks the patterns.
func New(opts Options) (*Source, error) {
	if len(opts.Patterns) == 0 {
		return nil, errors.New("files: no pattern")
	}
	for _, p := range opts.Patterns {
		if err := p.check(); err != nil {
			return nil, err
		}
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Source{opts: opts, now: time.Now, last: map[string]cosmicdust.ContainerState{}}, nil
}

// Runtime is cosmicdust.RuntimeFile.
func (s *Source) Runtime() string { return cosmicdust.RuntimeFile }

// Watch sends the mark that has the tracker list the files, and then waits:
// files have no events of their own.
func (s *Source) Watch(ctx context.Context, out chan<- cosmicdust.Event) error {
	mark := cosmicdust.Event{Time: s.now(), Runtime: cosmicdust.RuntimeFile, Action: "resync",
		Kind: cosmicdust.KindResync, Fields: map[string]string{"reason": "start"}}
	select {
	case out <- mark:
	case <-ctx.Done():
		return nil
	}
	<-ctx.Done()
	return nil
}

// List reports every regular file the patterns match, running. A name a
// rotation gives - name.1, name.20261218-093000, name.2.gz - is not a log of
// its own: the reader of name works through it.
func (s *Source) List(context.Context) (cosmicdust.Listing, error) {
	at := s.now()
	app := map[string]string{} // path -> application; the first pattern that matches wins
	for _, p := range s.opts.Patterns {
		paths, err := filepath.Glob(p.Glob)
		if err != nil {
			return cosmicdust.Listing{}, err // checked in New: cannot happen
		}
		for _, path := range paths {
			if _, dup := app[path]; dup || rotated(filepath.Base(path)) {
				continue
			}
			if fi, err := os.Stat(path); err != nil || !fi.Mode().IsRegular() {
				continue
			}
			app[path] = p.App
			if app[path] == "" {
				app[path] = DefaultApp(path)
			}
		}
	}
	paths := make([]string, 0, len(app))
	for path := range app {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	l := cosmicdust.Listing{At: at, Containers: make([]cosmicdust.ContainerState, 0, len(paths))}
	last := make(map[string]cosmicdust.ContainerState, len(paths))
	for _, path := range paths {
		cs := state(path, app[path])
		l.Containers = append(l.Containers, cs)
		last[cs.ID] = cs
	}
	s.mu.Lock()
	s.last = last
	s.mu.Unlock()
	return l, nil
}

// Describe reports a file as the last listing found it.
func (s *Source) Describe(_ context.Context, id string) (cosmicdust.ContainerState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cs, ok := s.last[id]
	if !ok {
		return cosmicdust.ContainerState{}, fmt.Errorf("files: no file %s", id)
	}
	return cs, nil
}

// ID is a file's container ID: a hash of its path, the same on every node and
// across restarts, in the shape of a container ID.
func ID(path string) string {
	sum := sha256.Sum256([]byte(path))
	return hex.EncodeToString(sum[:])
}

// DefaultApp is the application of a file no pattern names one for: its name
// without the extension, or the name if that leaves nothing.
func DefaultApp(path string) string {
	base := filepath.Base(path)
	if app := strings.TrimSuffix(base, filepath.Ext(base)); app != "" {
		return app
	}
	return base
}

// state is a file as a container. It has no start time: the file's own times
// say when it was written to, not when its program started, and a time that
// moved would read as a restart.
func state(path, app string) cosmicdust.ContainerState {
	return cosmicdust.ContainerState{
		ContainerRef: cosmicdust.ContainerRef{
			ID: ID(path), Name: path, App: app, Runtime: cosmicdust.RuntimeFile,
			LogPath: path, LogFormat: cosmicdust.LogFormatRaw,
		},
		State: cosmicdust.StateRunning,
	}
}

// rotated reports whether a file name is one a rotation gives: compressed, or
// with a number or a time of the kubelet's form after a last dot.
func rotated(name string) bool {
	if strings.HasSuffix(name, ".gz") {
		return true
	}
	i := strings.LastIndexByte(name, '.')
	if i <= 0 {
		return false
	}
	suffix := name[i+1:]
	if _, err := strconv.Atoi(suffix); err == nil {
		return true
	}
	_, err := time.Parse("20060102-150405", suffix)
	return err == nil
}
