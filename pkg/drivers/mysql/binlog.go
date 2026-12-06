package mysql

import (
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"time"

	binmysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/go-sql-driver/mysql"
	"github.com/sirupsen/logrus"
)

const defaultCDCBatchWindow = 16 * time.Millisecond

type binlogWatcher struct {
	db          *sql.DB
	schema      string
	syncer      replication.BinlogSyncerConfig
	batchWindow time.Duration
}

func newBinlogWatcher(dsn *mysql.Config, backendTLS *tls.Config) (*binlogWatcher, error) {
	window, hasWindow := dsn.Params["kineCDCBatchWindow"]
	raw, ok := dsn.Params["kineCDCServerID"]
	if !ok {
		if hasWindow {
			return nil, errors.New("kineCDCBatchWindow requires kineCDCServerID")
		}
		return nil, nil
	}
	delete(dsn.Params, "kineCDCServerID")
	id, err := strconv.ParseUint(raw, 10, 32)
	if err != nil || id == 0 {
		return nil, errors.New("kineCDCServerID must be a unique nonzero uint32")
	}

	batchWindow := defaultCDCBatchWindow
	if hasWindow {
		delete(dsn.Params, "kineCDCBatchWindow")
		batchWindow, err = time.ParseDuration(window)
		if err != nil || batchWindow < 0 {
			return nil, errors.New("kineCDCBatchWindow must be a non-negative duration")
		}
	}
	cfg := replication.BinlogSyncerConfig{
		ServerID:         uint32(id),
		Flavor:           "mysql",
		Host:             dsn.Addr,
		User:             dsn.User,
		Password:         dsn.Passwd,
		TLSConfig:        dsn.TLS,
		VerifyChecksum:   true,
		DisableRetrySync: true,
		EventCacheCount:  16,
		HeartbeatPeriod:  5 * time.Second,
		ReadTimeout:      15 * time.Second,
		Logger:           slog.New(slog.DiscardHandler),
	}
	if cfg.TLSConfig == nil && backendTLS != nil {
		cfg.TLSConfig = backendTLS.Clone()
	}
	if dsn.Net == "tcp" {
		host, port, err := net.SplitHostPort(dsn.Addr)
		if err != nil {
			return nil, err
		}
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return nil, fmt.Errorf("invalid MySQL CDC port %q", port)
		}
		cfg.Host, cfg.Port = host, uint16(n)
		if cfg.TLSConfig != nil && cfg.TLSConfig.ServerName == "" {
			cfg.TLSConfig = cfg.TLSConfig.Clone()
			cfg.TLSConfig.ServerName = host
		}
	} else if dsn.Net != "unix" {
		return nil, fmt.Errorf("unsupported MySQL CDC network %q", dsn.Net)
	}
	return &binlogWatcher{schema: dsn.DBName, syncer: cfg, batchWindow: batchWindow}, nil
}

// An open transaction can own an ID below MAX(id). Find the contiguous
// prefix in one consistent snapshot, ignoring holes left by compaction.
func (w *binlogWatcher) StartRevision(ctx context.Context) (int64, error) {
	var revision int64
	err := w.db.QueryRowContext(ctx, `
		WITH boundary AS (
			SELECT COALESCE(MAX(prev_revision),0) AS compact FROM kine WHERE name = 'compact_rev_key'
		), retained AS (
			SELECT id, compact + ROW_NUMBER() OVER (ORDER BY id) AS expected
			FROM kine JOIN boundary ON id > compact
		)
		SELECT COALESCE((SELECT MIN(expected) - 1 FROM retained WHERE id <> expected),
		                (SELECT MAX(id) FROM kine), 0)`).Scan(&revision)
	return revision, err
}

// Reattach at the current end of the binlog. SQL polling remains active during
// disconnects and reads every revision after its own cursor on the next wakeup.
func (w *binlogWatcher) Watch(ctx context.Context, notify func(int64)) {
	for ctx.Err() == nil {
		err := w.stream(ctx, notify)
		if ctx.Err() != nil {
			return
		}
		logrus.Warnf("MySQL CDC disconnected, continuing SQL polling: %v", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}

func (w *binlogWatcher) stream(ctx context.Context, notify func(int64)) error {
	pos, err := binlogPosition(ctx, w.db)
	if err != nil {
		return err
	}
	// Skip value decoding for changes outside this backend, including
	// physical deletes from compaction. Kine logical deletes are inserts.
	cfg := w.syncer
	cfg.RowsEventDecodeFunc = func(rows *replication.RowsEvent, data []byte) error {
		pos, err := rows.DecodeHeader(data)
		if err != nil || rows.Type() != replication.EnumRowsEventTypeInsert ||
			string(rows.Table.Schema) != w.schema || string(rows.Table.Table) != "kine" {
			return err
		}
		return rows.DecodeData(pos, data)
	}
	syncer := replication.NewBinlogSyncer(cfg)
	defer syncer.Close()
	stream, err := syncer.StartSync(pos)
	if err != nil {
		return err
	}
	// Cover commits between poll initialization (or disconnect) and the
	// position sampled above. Any later commit is already in this stream.
	var latest int64
	if err := w.db.QueryRowContext(ctx, "SELECT COALESCE(MAX(id), 0) FROM kine").Scan(&latest); err != nil {
		return err
	}
	notify(latest)
	logrus.Infof("Watching MySQL binlog for %s.kine", w.schema)
	if w.batchWindow > 0 {
		batch := &commitBatch{window: w.batchWindow, notify: notify}
		defer batch.flush()
		notify = batch.add
	}
	var maxRev int64
	for {
		event, err := stream.GetEvent(ctx)
		if err != nil {
			return err
		}
		observeCommit(event.Event, &maxRev, notify)
	}
}

func observeCommit(event replication.Event, maxRev *int64, notify func(int64)) {
	switch e := event.(type) {
	case *replication.RowsEvent:
		for _, row := range e.Rows {
			if len(row) == 0 {
				continue
			}
			// Signedness metadata is optional in the MySQL binlog.
			switch id := row[0].(type) {
			case int64:
				*maxRev = max(*maxRev, id)
			case uint64:
				*maxRev = max(*maxRev, int64(id))
			}
		}
	case *replication.XIDEvent:
		if *maxRev > 0 {
			notify(*maxRev)
		}
		*maxRev = 0
	case *replication.TransactionPayloadEvent:
		for _, inner := range e.Events {
			observeCommit(inner.Event, maxRev, notify)
		}
	case *replication.QueryEvent:
		// A new transaction cannot inherit a hint from a previous one.
		*maxRev = 0
	}
}

func binlogPosition(ctx context.Context, db *sql.DB) (binmysql.Position, error) {
	var pos binmysql.Position
	read := func(stmt string) error {
		// The other three columns describe filters and the executed GTID set.
		var unused any
		return db.QueryRowContext(ctx, stmt).Scan(&pos.Name, &pos.Pos, &unused, &unused, &unused)
	}
	err := read("SHOW BINARY LOG STATUS")
	var myErr *mysql.MySQLError
	if errors.As(err, &myErr) && myErr.Number == 1064 {
		err = read("SHOW MASTER STATUS") // MySQL before 8.4
	}
	if errors.Is(err, sql.ErrNoRows) {
		err = errors.New("MySQL binary logging is disabled")
	}
	return pos, err
}
