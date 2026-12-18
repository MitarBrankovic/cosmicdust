package node_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/c12s/cosmicdust/internal/runtime/files"
	"github.com/c12s/cosmicdust/internal/store"
	"github.com/c12s/cosmicdust/pkg/cosmicdust"
	"github.com/c12s/cosmicdust/pkg/node"
)

// appendLines writes <prefix>-<i> for i in [from, to].
func appendLines(t *testing.T, path, prefix string, from, to int) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	var b strings.Builder
	for i := from; i <= to; i++ {
		fmt.Fprintf(&b, "%s-%d\n", prefix, i)
	}
	if _, err := f.WriteString(b.String()); err != nil {
		t.Fatal(err)
	}
}

// storedRows reads every log row of the node's store.
func storedRows(t *testing.T, n *node.Node, root string) []store.LogRow {
	t.Helper()
	refs, err := n.Store().Unsynced(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var rows []store.LogRow
	for _, r := range refs {
		if r.Table != "logs" {
			continue
		}
		got, err := parquet.ReadFile[store.LogRow](filepath.Join(root, filepath.FromSlash(r.Path)))
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, got...)
	}
	return rows
}

// waitRows waits until the store holds want log rows.
func waitRows(t *testing.T, n *node.Node, want int64) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		refs, err := n.Store().Unsynced(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		var rows int64
		for _, r := range refs {
			if r.Table == "logs" {
				rows += r.Rows
			}
		}
		if rows == want {
			return
		}
		if rows > want || time.Now().After(deadline) {
			t.Fatalf("%d rows in the store, want %d", rows, want)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestNodeFiles follows plain files only, with no runtime: a file there at
// the start, one that appears later, a rotation by renaming, and a restart
// with lines written while the node was down. Every line is in the store
// once, under its file's path and application.
func TestNodeFiles(t *testing.T) {
	dir := t.TempDir()
	logs := filepath.Join(dir, "logs")
	if err := os.MkdirAll(logs, 0o755); err != nil {
		t.Fatal(err)
	}
	app, vm := filepath.Join(logs, "app.log"), filepath.Join(logs, "vm.log")
	opts := node.Options{
		DataDir: filepath.Join(dir, "data"),
		Files: &node.FilesOptions{Every: 100 * time.Millisecond, Patterns: []node.FilePattern{
			{Glob: app, App: "edge"},
			{Glob: filepath.Join(logs, "*.log")}, // vm.log: the application is its name
		}},
		WAL:    node.WALOptions{SegmentAge: 100 * time.Millisecond},
		Store:  node.StoreOptions{ConvertEvery: 100 * time.Millisecond, Reserve: -1, Quota: -1},
		Logger: quiet(),
	}
	start := func() (*node.Node, func()) {
		t.Helper()
		n, err := node.New(opts)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- n.Run(ctx) }()
		return n, func() {
			cancel()
			if err := <-done; err != nil {
				t.Fatalf("Run: %v", err)
			}
		}
	}

	appendLines(t, app, "app", 1, 100)
	n, stop := start()
	waitRows(t, n, 100)
	appendLines(t, app, "app", 101, 150)
	if err := os.Rename(app, app+".1"); err != nil {
		t.Fatal(err)
	}
	appendLines(t, app, "app", 151, 200)
	appendLines(t, vm, "vm", 1, 20) // found at the next listing
	waitRows(t, n, 220)
	stop()

	appendLines(t, app, "app", 201, 230) // while the node is down
	n, stop = start()
	defer stop()
	waitRows(t, n, 250)

	seen := map[string]int{}
	for _, r := range storedRows(t, n, filepath.Join(dir, "data", "store")) {
		seen[r.Line]++
		path, want := app, "edge"
		if strings.HasPrefix(r.Line, "vm-") {
			path, want = vm, "vm"
		}
		if r.Name != path || r.App != want || r.ContainerID != files.ID(path) || r.Source != "file-raw" ||
			r.Stream != "stdout" || r.State != string(cosmicdust.StateRunning) || r.Node != n.ID() {
			t.Fatalf("row %+v", r)
		}
	}
	for prefix, last := range map[string]int{"app": 230, "vm": 20} {
		for i := 1; i <= last; i++ {
			if line := fmt.Sprintf("%s-%d", prefix, i); seen[line] != 1 {
				t.Fatalf("%s stored %d times", line, seen[line])
			}
		}
	}
	if len(seen) != 250 {
		t.Fatalf("%d distinct lines, want 250", len(seen))
	}
}

func TestNewChecksFiles(t *testing.T) {
	_, err := node.New(node.Options{DataDir: t.TempDir(), Logger: quiet(),
		Files: &node.FilesOptions{Patterns: []node.FilePattern{{Glob: "relative/*.log"}}}})
	if err == nil {
		t.Error("New with a relative pattern succeeded")
	}
	_, err = node.New(node.Options{DataDir: t.TempDir(), Logger: quiet(), Files: &node.FilesOptions{}})
	if err == nil {
		t.Error("New with Files and no pattern succeeded")
	}
}
