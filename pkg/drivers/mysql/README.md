## Endpoint Format

```
mysql://username:password@tcp(hostname:3306)/database-name
```

If you only supply `mysql://` as the endpoint, kine will attempt to do the following:
* Connect to the MySQL socket at `/var/run/mysqld/mysqld.sock` using the root user and no password
* Create a database with the name `kubernetes`

## Binlog wakeups for cross-instance watches

On MySQL with InnoDB and row-based binary logging, set a different
`kineCDCServerID` on each Kine instance that should receive commit hints.

```text
mysql://username:password@tcp(hostname:3306)/database-name?kineCDCServerID=41001
```

Choose an ID between 1 and 4294967295 that is unused by any server, replica,
or binlog consumer in the replication topology. Use the same writable source
for SQL and replication. The binary log must include the Kine schema. The
endpoint user needs the global `REPLICATION CLIENT` and `REPLICATION SLAVE`
privileges in addition to its normal database grants. The replication
connection can read binlog data for the entire source. It uses the endpoint
credentials and TLS settings. [MySQL replication account](https://dev.mysql.com/doc/refman/8.0/en/replication-howto-repuser.html) · [Binary log status](https://dev.mysql.com/doc/refman/8.4/en/show-binary-log-status.html)

One listener per backend follows committed inserts into its `kine` table.
With the default `kineCDCBatchWindow=16ms`, the listener tracks the arrival
times of matching transaction commits. One or two commits in a rolling window
wake the SQL reader immediately. When three arrive within the window, hints
share the next wakeup, due one window after the last notification. Later
arrivals cannot extend an open batch. The timer flushes the tail even if
writes stop, and sparse traffic resumes immediate notifications. Append
`&kineCDCBatchWindow=0` to the CDC endpoint for immediate per-commit wakeups,
or use a positive Go duration to tune the latency/query-count tradeoff.
Local-write notifications and the periodic SQL fallback operate independently.

The SQL reader fetches revisions in order and sends batches through the existing watch broadcaster.
Historical reads, gap handling and compaction use the same SQL path. Periodic
polls continue at `--datastore-poll-interval` (default 1s). A disconnected
listener retries after five seconds at the current binlog position. SQL can
collect missed rows during the outage and after reconnect.

Omit the parameter to use polling alone. See the
[latency, throughput and SQL query measurements](../../../docs/mysql-cdc-watch.md).

In CDC mode the reader starts at the contiguous prefix of retained revisions.
The initial query scans IDs above the compaction boundary once per backend
watch loop. A high binlog ID can arrive before a lower transaction commits.
Live delivery and historical watch catch-up stop at the contiguous cursor.
The reader waits for the lower row or an InnoDB gap-fill insert to resolve the
hole. Long-running transactions can therefore delay subsequent watch events.
