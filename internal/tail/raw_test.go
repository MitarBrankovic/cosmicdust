package tail

import (
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/c12s/cosmicdust/pkg/cosmicdust"
)

// openRaw reads path as a plain file, from a position.
func openRaw(t *testing.T, path string, st *Stats, maxMessage int, from cosmicdust.Position) *reader {
	t.Helper()
	src := NewSource(SourceOptions{ReadBuf: 4096, MaxMessage: maxMessage, Logger: slog.New(slog.DiscardHandler)}, st)
	r, err := src.open(cosmicdust.ContainerRef{ID: "f", LogPath: path, LogFormat: cosmicdust.LogFormatRaw}, from)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func appendTo(t *testing.T, path, s string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if _, err := f.WriteString(s); err != nil {
		t.Fatal(err)
	}
}

func texts(recs []rec) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = r.text
	}
	return out
}

// A plain file is one message a line, as written: a JSON line stays as it is,
// an empty line is a message, a carriage return before the newline goes, a
// line over the message limit is cut, and a line not finished yet waits.
func TestRawLines(t *testing.T) {
	path := t.TempDir() + "/console.log"
	appendTo(t, path, "boot\r\n{\"level\":\"info\",\"msg\":\"up\"}\n\n"+strings.Repeat("x", 50)+"\nhalf")
	st := &Stats{}
	r := openRaw(t, path, st, 40, cosmicdust.Position{})
	recs := next(t, r)
	want := []string{"boot", `{"level":"info","msg":"up"}`, "", strings.Repeat("x", 40)}
	if got := texts(recs); strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("got %q, want %q", got, want)
	}
	for i, x := range recs {
		if x.Source != "file-raw" || x.Stream != "stdout" || x.ContainerID != "f" || x.Time.IsZero() || x.Parts != 0 {
			t.Fatalf("record %d: %+v", i, x.Record)
		}
	}
	if !recs[3].Truncated || st.truncatedMessages.Load() != 1 {
		t.Fatal("the long line was not marked cut")
	}
	appendTo(t, path, "-done\n")
	if got := texts(next(t, r)); len(got) != 1 || got[0] != "half-done" {
		t.Fatalf("after the rest of the line: %q", got)
	}
}

// A plain file is followed across a rotation by renaming, as logrotate does
// it, and after a truncation in place (copytruncate); a restart from the
// position of the last record goes on with the next line, in whatever file
// it now is.
func TestRawRotationTruncationAndResume(t *testing.T) {
	path := t.TempDir() + "/app.log"
	n := 0
	write := func(k int) {
		var b strings.Builder
		for range k {
			n++
			fmt.Fprintf(&b, "line-%d\n", n)
		}
		appendTo(t, path, b.String())
	}
	write(10)
	r := openRaw(t, path, &Stats{}, 0, cosmicdust.Position{})
	expectRange(t, next(t, r), 1, 10)

	write(5) // lines 11-15 before the rotation, read after it
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	write(5)
	expectRange(t, next(t, r), 11, 20)

	if err := os.Truncate(path, 0); err != nil { // copytruncate
		t.Fatal(err)
	}
	write(3)
	recs := next(t, r)
	expectRange(t, recs, 21, 23)

	// The agent stops after line 23; meanwhile the file rotates again and
	// more is written.
	resume := recs[len(recs)-1].Commit
	_ = r.Close()
	write(2)
	if err := os.Rename(path+".1", path+".2"); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	write(4)
	expectRange(t, next(t, openRaw(t, path, &Stats{}, 0, resume)), 24, 29)
}
