package mysql

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/k3s-io/kine/pkg/server"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
)

func TestBinlogConfig(t *testing.T) {
	const base = "user@tcp(db.example:3306)/k8s"
	for _, id := range []string{"0", "4294967296", "true", ""} {
		dsn, err := prepareConfig(base+"?kineCDCServerID="+id, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := binlogConfig(dsn, nil); err == nil {
			t.Errorf("accepted invalid replication ID %q", id)
		}
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	dsn, err := prepareConfig(base+"?kineCDCServerID=31&sql_mode=TRADITIONAL", tlsConfig)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := binlogConfig(dsn, tlsConfig)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ServerID != 31 || cfg.TLSConfig.ServerName != "db.example" || cfg.TLSConfig.MinVersion != tls.VersionTLS12 {
		t.Fatal("replication connection did not retain ID or backend TLS settings")
	}
	if _, ok := dsn.Params["kineCDCServerID"]; ok || dsn.Params["sql_mode"] != "TRADITIONAL" {
		t.Fatal("wrong SQL session parameters after extracting replication ID")
	}
}

func TestCDCWatchProgress(t *testing.T) {
	writerDSN, readerDSN := os.Getenv("KINE_BENCH_WRITER_DSN"), os.Getenv("KINE_BENCH_READER_DSN")
	if writerDSN == "" || !strings.Contains(readerDSN, "kineCDCServerID=") {
		t.Skip("set test database DSNs and enable CDC on the reader")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	writer := startBackend(t, ctx, &wg, writerDSN, time.Second)
	reader := startBackend(t, ctx, &wg, readerDSN, time.Minute)

	grpcServer := grpc.NewServer()
	server.New(reader, "mysql", time.Hour, "").Register(grpcServer)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go grpcServer.Serve(listener)
	defer grpcServer.Stop()
	client, err := clientv3.New(clientv3.Config{Endpoints: []string{listener.Addr().String()}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	key := fmt.Sprintf("/cdc-semantic/%d", time.Now().UnixNano())
	watch := client.Watch(ctx, key, clientv3.WithCreatedNotify(), clientv3.WithPrevKV(), clientv3.WithProgressNotify())
	if response := <-watch; !response.Created {
		t.Fatalf("watch creation failed: %v", response.Err())
	}
	createRev, err := writer.Create(ctx, key, []byte("first"), 0)
	if err != nil {
		t.Fatal(err)
	}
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
	if err != nil {
		t.Fatal(err)
	}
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
