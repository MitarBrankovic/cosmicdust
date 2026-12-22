package startup

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/c12s/cosmicdust/internal/server/admission"
	"github.com/c12s/cosmicdust/internal/server/configs"
	"github.com/c12s/cosmicdust/pkg/api"
)

func busyConfig(t *testing.T) *configs.Config {
	return &configs.Config{SubjectPrefix: "cosmicdust", GrpcAddress: "127.0.0.1:0", HttpAddress: "127.0.0.1:0",
		DataDir: t.TempDir(), EsIndexPrefix: "cosmicdust", EsReplicas: -1, PartialIdle: time.Minute,
		CleanupEvery: time.Hour, LogLevel: "error", Retention: configs.DefaultRetention(), BusyRetry: 3 * time.Second}
}

func metricsText(t *testing.T, app *App) string {
	t.Helper()
	resp, err := http.Get("http://" + app.HTTPAddr().String() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// The service measures itself before it takes the first upload: with less
// free disk than it keeps, a new upload and an urgent event are answered busy
// at once, with the configured time, and the metrics say so.
func TestBusyWhenTheDiskIsFull(t *testing.T) {
	cfg := busyConfig(t)
	cfg.MinFreeDisk = 1 << 62
	app := start(t, cfg)
	defer app.GracefulStop(context.Background())

	data := nodeFile(t, "web", 10)
	ack := uploadGRPC(t, app.GRPCAddr(), refOf("p1.parquet", data), data)
	if ack.Ok || !ack.Busy || ack.RetryAfterMs != 3000 || !strings.Contains(ack.Error, admission.ReasonDisk) {
		t.Fatalf("upload %+v, want busy for the disk", ack)
	}
	conn, err := grpc.NewClient(app.GRPCAddr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	ev := &api.Event{Node: "n1", Ts: time.Now().UnixNano(), Runtime: "docker", ContainerId: "c1", Action: "die",
		Kind: "exit", ExitCode: 1}
	if ack, err := api.NewSyncClient(conn).Urgent(context.Background(), ev); err != nil || !ack.Busy {
		t.Fatalf("urgent %+v %v, want busy", ack, err)
	}
	m := metricsText(t, app)
	for _, want := range []string{"cosmicdust_server_busy 1", `cosmicdust_server_uploads_busy_total{reason="disk"} 1`,
		"cosmicdust_server_urgent_events_busy_total 1"} {
		if !strings.Contains(m, want) {
			t.Errorf("metrics without %q", want)
		}
	}
}

// With Elasticsearch away, what is archived waits for the index; once it is
// more than the service allows, new uploads are answered busy.
func TestBusyWhileTheIndexIsBehind(t *testing.T) {
	cfg := busyConfig(t)
	cfg.EsAddress = "http://127.0.0.1:1" // nothing listens
	cfg.MaxBacklog = 1
	app := start(t, cfg)
	defer app.GracefulStop(context.Background())

	data := nodeFile(t, "web", 10)
	if ack := uploadGRPC(t, app.GRPCAddr(), refOf("p0.parquet", data), data); !ack.Stored {
		t.Fatalf("first upload %+v", ack)
	}
	n := 0
	waitFor(t, "a busy answer for the backlog", func() bool {
		n++
		ack := uploadGRPC(t, app.GRPCAddr(), refOf(fmt.Sprintf("p%d.parquet", n), data), data)
		return ack.Busy && strings.Contains(ack.Error, admission.ReasonBacklog)
	})
	if m := metricsText(t, app); !strings.Contains(m, "cosmicdust_server_busy 1") {
		t.Error("metrics do not say busy")
	}
}
