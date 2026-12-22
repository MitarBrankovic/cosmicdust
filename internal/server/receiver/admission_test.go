package receiver

import (
	"bytes"
	"slices"
	"testing"
	"time"

	"github.com/c12s/cosmicdust/pkg/api"
)

// gate lets in up to max uploads, or none while closed.
type gate struct {
	max    int
	closed bool
	asked  []int
}

func (g *gate) Upload(inProgress int) (bool, string, time.Duration) {
	g.asked = append(g.asked, inProgress)
	if g.closed || inProgress >= g.max {
		return false, "full", 3 * time.Second
	}
	return true, "", 0
}

// A new upload asks the admission at its probe; a refused one is answered
// busy, with the time to come back. An upload already let in or begun, a
// continued one and a duplicate are never refused.
func TestAdmission(t *testing.T) {
	fx := open(t, t.TempDir())
	g := &gate{max: 1}
	fx.r.SetAdmission(g)
	data := bytes.Repeat([]byte("admit"), 1000)
	a, b, c := ref("a.parquet", data), ref("b.parquet", data), ref("c.parquet", data)

	if ack := fx.r.Chunk(&api.Chunk{File: a, Upload: 1, Probe: true}); !ack.Ok || ack.Busy {
		t.Fatalf("first probe %+v", ack)
	}
	// a is let in and not begun: it counts, and its own probe again is fine.
	if ack := fx.r.Chunk(&api.Chunk{File: b, Upload: 2, Probe: true}); ack.Ok || !ack.Busy || ack.RetryAfterMs != 3000 ||
		ack.Error == "" {
		t.Fatalf("second probe %+v, want busy", ack)
	}
	if ack := fx.r.Chunk(&api.Chunk{File: a, Upload: 3, Probe: true}); !ack.Ok || ack.Busy {
		t.Fatalf("a probed again %+v", ack)
	}
	fx.r.Chunk(&api.Chunk{File: a, Upload: 3, Offset: 0, Data: data[:1000]}) // begun, then the link broke
	if fx.r.Uploads() != 1 {
		t.Fatalf("uploads %d", fx.r.Uploads())
	}
	g.closed = true
	if ack := fx.r.Chunk(&api.Chunk{File: a, Upload: 4, Probe: true}); !ack.Ok || ack.Have != 1000 {
		t.Fatalf("a continued while closed %+v", ack)
	}
	if ack := send(fx.r, a, data, 4, 1000, 1000); !ack.Stored {
		t.Fatalf("a %+v", ack)
	}
	if ack := fx.r.Chunk(&api.Chunk{File: a, Upload: 5, Probe: true}); !ack.Duplicate {
		t.Fatalf("a again while closed %+v, want a duplicate", ack)
	}
	if ack := fx.r.Chunk(&api.Chunk{File: c, Upload: 6, Probe: true}); !ack.Busy {
		t.Fatalf("c while closed %+v", ack)
	}
	g.closed = false
	if ack := fx.r.Chunk(&api.Chunk{File: b, Upload: 7, Probe: true}); !ack.Ok || ack.Busy {
		t.Fatalf("b after a finished %+v", ack)
	}
	if fx.r.Stats.Busy.Load() != 2 {
		t.Errorf("busy %d", fx.r.Stats.Busy.Load())
	}
	// Asked only for new uploads, with what was in progress at the time.
	if want := []int{0, 1, 0, 0}; !slices.Equal(g.asked, want) {
		t.Errorf("asked with %v, want %v", g.asked, want)
	}
}
