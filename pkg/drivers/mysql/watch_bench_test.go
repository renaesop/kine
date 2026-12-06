package mysql

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/server"
)

var (
	writes    = flag.Int("watch-writes", 300, "number of keys to create")
	groupSize = flag.Int("watch-group-size", 1, "writes per scheduled group")
	period    = flag.Duration("watch-period", 20*time.Millisecond, "target time between groups (0 for burst)")
	interval  = flag.Duration("watch-poll", time.Second, "reader SQL poll interval")
)

// Run against a dedicated, disposable MySQL server. The two backends share a
// database but have separate connection pools, broadcasters, and poll cursors.
func TestCrossInstanceWatchLoad(t *testing.T) {
	writerDSN, readerDSN := os.Getenv("KINE_BENCH_WRITER_DSN"), os.Getenv("KINE_BENCH_READER_DSN")
	if writerDSN == "" || readerDSN == "" {
		t.Skip("set KINE_BENCH_WRITER_DSN and KINE_BENCH_READER_DSN")
	}
	if *groupSize < 1 || *writes < 1 || *period < 0 || *interval <= 0 {
		t.Fatal("invalid watch load parameters")
	}
	ctx, cancel := context.WithTimeout(t.Context(), *period*time.Duration(*writes)+2*time.Minute)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	writer := startBackend(t, ctx, &wg, writerDSN, time.Second)
	reader := startBackend(t, ctx, &wg, readerDSN, *interval)
	watch := reader.Watch(ctx, 0)
	db, err := sql.Open("mysql", writerDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	selects := func() int64 {
		var name string
		var n int64
		if err := db.QueryRowContext(ctx, "SHOW GLOBAL STATUS LIKE 'Com_select'").Scan(&name, &n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	time.Sleep(2 * time.Second)
	before := selects()
	time.Sleep(3 * time.Second)
	active := selects()
	start := time.Now()
	prefix := fmt.Sprintf("/cdc-bench/%d/", start.UnixNano())
	type observation struct {
		key string
		rev int64
		at  time.Time
	}
	received := make(chan observation, *writes)
	go func() {
		defer close(received)
		for batch := range watch.Eventc {
			for _, e := range batch.Events {
				if strings.HasPrefix(e.KV.Key, prefix) {
					received <- observation{e.KV.Key, e.KV.ModRevision, time.Now()}
				}
			}
		}
	}()
	starts, revisions := make([]time.Time, *writes), make([]int64, *writes)
	value := make([]byte, 256)
	for i := range starts {
		time.Sleep(time.Until(start.Add(time.Duration(i / *groupSize) * *period)))
		starts[i] = time.Now()
		rev, err := writer.Create(ctx, fmt.Sprintf("%s%d", prefix, i), value, 0)
		if err != nil {
			t.Fatal(err)
		}
		revisions[i] = rev
	}
	var latencies []float64
	var elapsed time.Duration
	for i := range starts {
		select {
		case event, ok := <-received:
			if !ok || event.key != fmt.Sprintf("%s%d", prefix, i) || event.rev != revisions[i] {
				t.Fatalf("unexpected event %d: %+v", i, event)
			}
			latencies = append(latencies, float64(event.at.Sub(starts[i]))/float64(time.Millisecond))
			elapsed = event.at.Sub(start)
		case <-ctx.Done():
			t.Fatalf("received %d of %d events: %v", i, *writes, ctx.Err())
		}
	}
	slices.Sort(latencies)
	percentile := func(p float64) float64 { return latencies[int(math.Ceil(p*float64(*writes)))-1] }
	t.Logf("events=%d p50_ms=%.3f p95_ms=%.3f p99_ms=%.3f delivered_per_s=%.1f active_selects=%d idle_selects_3s=%d",
		*writes, percentile(.50), percentile(.95), percentile(.99), float64(*writes)/elapsed.Seconds(), selects()-active, active-before)
}

func startBackend(t *testing.T, ctx context.Context, wg *sync.WaitGroup, dsn string, interval time.Duration) server.Backend {
	t.Helper()
	_, backend, err := New(ctx, wg, &drivers.Config{DataSourceName: dsn, PollInterval: interval, PollBatchSize: 500, CompactBatchSize: 1000})
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.Start(ctx); err != nil {
		t.Fatal(err)
	}
	return backend
}
