package mysql

import (
	"context"
	"crypto/tls"
	"database/sql"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/server"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
)

func TestBinlogConfig(t *testing.T) {
	const base = "user@tcp(db.example:3306)/k8s"
	for _, id := range []string{"0", "4294967296", "true", ""} {
		dsn, err := prepareConfig(base+"?kineCDCServerID="+id, nil)
		checkErr(t, err)
		if _, err := newBinlogWatcher(dsn, nil); err == nil {
			t.Errorf("accepted invalid replication ID %q", id)
		}
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	dsn, err := prepareConfig(base+"?kineCDCServerID=31&kineCDCBatchWindow=8ms&sql_mode=TRADITIONAL", tlsConfig)
	checkErr(t, err)
	cfg, err := newBinlogWatcher(dsn, tlsConfig)
	checkErr(t, err)
	if cfg.batchWindow != 8*time.Millisecond {
		t.Fatalf("unexpected batch window %v", cfg.batchWindow)
	}
	if cfg.syncer.ServerID != 31 || cfg.syncer.TLSConfig.ServerName != "db.example" || cfg.syncer.TLSConfig.MinVersion != tls.VersionTLS12 {
		t.Fatal("replication connection did not retain ID or backend TLS settings")
	}
	if _, ok := dsn.Params["kineCDCServerID"]; ok || len(dsn.Params) != 1 || dsn.Params["sql_mode"] != "TRADITIONAL" {
		t.Fatal("wrong SQL session parameters after extracting replication ID")
	}
}

func TestBinlogBatchWindow(t *testing.T) {
	for _, tc := range []struct {
		query  string
		window time.Duration
		valid  bool
	}{
		{"kineCDCServerID=42", defaultCDCBatchWindow, true},
		{"kineCDCServerID=42&kineCDCBatchWindow=0", 0, true},
		{"kineCDCServerID=42&kineCDCBatchWindow=-1ms", 0, false},
		{"kineCDCServerID=42&kineCDCBatchWindow=x", 0, false},
		{"kineCDCBatchWindow=1ms", 0, false},
	} {
		dsn, err := prepareConfig("user@tcp(localhost:3306)/k8s?"+tc.query, nil)
		checkErr(t, err)
		cfg, err := newBinlogWatcher(dsn, nil)
		if (err == nil) != tc.valid || (tc.valid && cfg.batchWindow != tc.window) {
			t.Errorf("unexpected batch configuration for %q: %v", tc.query, err)
		}
	}
}

func TestCDCWatchProgress(t *testing.T) {
	writerDSN, readerDSN := testDSNs(t)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	writer := newTestBackend(t, ctx, &wg, writerDSN, time.Second)
	reader := newTestBackend(t, ctx, &wg, readerDSN, time.Minute)

	grpcServer := grpc.NewServer()
	server.New(reader, "mysql", time.Hour, "").Register(grpcServer)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	checkErr(t, err)
	go grpcServer.Serve(listener)
	defer grpcServer.Stop()
	client, err := clientv3.New(clientv3.Config{Endpoints: []string{listener.Addr().String()}})
	checkErr(t, err)
	defer client.Close()
	key := fmt.Sprintf("/cdc-semantic/%d", time.Now().UnixNano())
	watch := client.Watch(ctx, key, clientv3.WithCreatedNotify(), clientv3.WithPrevKV(), clientv3.WithProgressNotify())
	if response := <-watch; !response.Created {
		t.Fatalf("watch creation failed: %v", response.Err())
	}
	createRev, err := writer.Create(ctx, key, []byte("first"), 0)
	checkErr(t, err)
	updateRev, _, updated, err := writer.Update(ctx, key, []byte("second"), createRev, 0)
	if err != nil || !updated {
		t.Fatalf("update failed: %v", err)
	}
	deleteRev, _, deleted, err := writer.Delete(ctx, key, updateRev)
	if err != nil || !deleted {
		t.Fatalf("delete failed: %v", err)
	}

	// An unrelated commit also covers a stream attached just after these
	// writes. Progress may pass this revision only after all events arrive.
	unrelated, err := writer.Create(ctx, key+"/other", nil, 0)
	checkErr(t, err)
	expected := []int64{createRev, updateRev, deleteRev}
	seen := 0
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("timed out after %d events", seen)
		case now := <-tick.C:
			// If the stream attached after the initial writes, the next
			// commit wakes the reader and also exercises SQL catch-up.
			if seen == 0 {
				if _, err := writer.Create(ctx, fmt.Sprintf("%s/%d", key, now.UnixNano()), nil, 0); err != nil {
					t.Fatal(err)
				}
			}
			if err := client.RequestProgress(ctx); err != nil {
				t.Fatal(err)
			}
		case response, ok := <-watch:
			if !ok || response.Err() != nil {
				t.Fatalf("watch failed: %v", response.Err())
			}
			for _, e := range response.Events {
				if seen >= len(expected) || string(e.Kv.Key) != key || e.Kv.ModRevision != expected[seen] {
					t.Fatalf("unexpected event %d: %v", seen, e)
				}
				switch seen {
				case 0:
					if !e.IsCreate() || string(e.Kv.Value) != "first" {
						t.Fatal("incorrect create")
					}
				case 1:
					if !e.IsModify() || string(e.Kv.Value) != "second" || e.PrevKv == nil || e.PrevKv.ModRevision != createRev || string(e.PrevKv.Value) != "first" {
						t.Fatal("incorrect update or PrevKV")
					}
				case 2:
					if e.Type != clientv3.EventTypeDelete || e.PrevKv == nil || e.PrevKv.ModRevision != updateRev || string(e.PrevKv.Value) != "second" {
						t.Fatal("incorrect delete or PrevKV")
					}
				}
				seen++
			}
			if response.IsProgressNotify() {
				if seen < len(expected) && response.Header.Revision >= expected[seen] {
					t.Fatal("progress overtook an event")
				}
				if response.Header.Revision >= unrelated {
					return
				}
			}
		}
	}
}

// Hold an inserted row across a later commit and multiple lock wait timeouts.
// Exercise an established watch, a historical watch opened inside the gap,
// and a backend first attached while the higher ID is already visible.
func TestCDCOutOfOrderCommit(t *testing.T) {
	writerDSN, readerDSN := testDSNs(t)
	for _, scenario := range []string{"live", "cold", "rollback"} {
		t.Run(scenario, func(t *testing.T) {
			cold := scenario == "cold"
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			var wg sync.WaitGroup
			defer func() { cancel(); wg.Wait() }()
			db, err := sql.Open("mysql", writerDSN)
			checkErr(t, err)
			defer db.Close()
			if _, err := db.ExecContext(ctx, "SELECT 1 FROM kine LIMIT 1"); err != nil {
				// Create the schema for a fresh integration database.
				newTestBackend(t, ctx, &wg, writerDSN, time.Hour)
			}
			var reader server.Backend
			var watches []server.WatchResult
			startReader := func() {
				reader = newTestBackend(t, ctx, &wg, readerDSN+"&innodb_lock_wait_timeout=1", 250*time.Millisecond)
				watches = append(watches, reader.Watch(ctx, 0))
			}
			if !cold {
				startReader()
			}
			tx, err := db.BeginTx(ctx, nil)
			checkErr(t, err)
			defer tx.Rollback()
			prefix := fmt.Sprintf("/cdc-order/%d/", time.Now().UnixNano())
			const insert = "INSERT INTO kine(name,created,deleted,create_revision,prev_revision,lease) VALUES(?,1,0,0,0,0)"
			r, err := tx.ExecContext(ctx, insert, prefix+"low")
			checkErr(t, err)
			low, err := r.LastInsertId()
			checkErr(t, err)
			r, err = db.ExecContext(ctx, insert, prefix+"high")
			checkErr(t, err)
			high, err := r.LastInsertId()
			if err != nil || high != low+1 {
				t.Fatalf("expected adjacent IDs, got %d and %d (%v)", low, high, err)
			}
			if cold {
				startReader()
			}
			watches = append(watches, reader.Watch(ctx, low))
			// The SQL history scan can see high now. No watch may claim it.
			for _, w := range watches {
				if w.CurrentRevision >= low {
					t.Fatalf("initial watch cursor %d crossed unresolved %d", w.CurrentRevision, low)
				}
			}
			time.Sleep(2500 * time.Millisecond)
			for _, w := range watches {
			drain:
				for {
					select {
					case b, ok := <-w.Eventc:
						if !ok || b.CurrentRev >= low {
							t.Fatalf("premature batch %+v", b)
						}
					default:
						break drain
					}
				}
			}
			first := low
			if scenario == "rollback" {
				err = tx.Rollback()
				first = high // the poller inserts a hidden fill for low
			} else {
				err = tx.Commit()
			}
			checkErr(t, err)
			for _, w := range watches {
				expected := first
				for expected <= high {
					select {
					case b, ok := <-w.Eventc:
						if !ok {
							t.Fatal("watch closed")
						}
						for _, e := range b.Events {
							if e.KV.ModRevision < low {
								continue
							}
							if e.KV.ModRevision != expected || !strings.HasPrefix(e.KV.Key, prefix) {
								t.Fatalf("expected %d, got %d", expected, e.KV.ModRevision)
							}
							expected++
						}
					case <-ctx.Done():
						t.Fatalf("missing revision %d", expected)
					}
				}
			}
			if scenario == "rollback" {
				replay := reader.Watch(ctx, low)
				batch := <-replay.Eventc
				if len(batch.Events) != 1 || batch.Events[0].KV.ModRevision != high || batch.Events[0].KV.Key != prefix+"high" {
					t.Fatalf("unexpected rollback replay: %+v", batch)
				}
			}
		})
	}
}

func newTestBackend(t *testing.T, ctx context.Context, wg *sync.WaitGroup, dsn string, interval time.Duration) server.Backend {
	t.Helper()
	_, backend, err := New(ctx, wg, &drivers.Config{DataSourceName: dsn, PollInterval: interval, PollBatchSize: 500, CompactBatchSize: 1000})
	checkErr(t, err)
	checkErr(t, backend.Start(ctx))
	return backend
}

func checkErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func testDSNs(t *testing.T) (string, string) {
	t.Helper()
	writerDSN, readerDSN := os.Getenv("KINE_BENCH_WRITER_DSN"), os.Getenv("KINE_BENCH_READER_DSN")
	if writerDSN == "" || !strings.Contains(readerDSN, "kineCDCServerID=") {
		t.Skip("set test database DSNs and enable CDC on the reader")
	}
	return writerDSN, readerDSN
}
