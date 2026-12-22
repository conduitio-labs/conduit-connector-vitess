# Conduit Connector Vitess

## General

The [Vitess](https://vitess.io/) connector is one of [Conduit](https://github.com/ConduitIO/conduit) plugins. It
provides both, a source and a destination Vitess connector.

### Prerequisites

- [Go](https://go.dev/) 1.21
- [MySQL](https://www.mysql.com/) versions 5.7 to 8.0 with binlog enabled
- [Vitess](https://vitess.io/docs/14.0/get-started/) v14.0
- [Docker](https://www.docker.com/) and [docker-compose](https://docs.docker.com/compose/)
- (optional) [golangci-lint](https://github.com/golangci/golangci-lint)

### How to build it

Run `make build`.

### Testing

Run `make test` to run all the unit and integration tests, which require Docker and Compose V2 to be installed and
running. The command will handle starting and stopping docker containers for you.

## Source

The Vitess Source Connector connects to a VTGate with the provided `address`, `keyspace` and `tabletType` and starts
creating records for each change detected in a table.

Upon starting, the source takes a snapshot of a given table in the database, then switches into CDC mode. In CDC mode,
the plugin reads events from a VStream. In order for this to work correctly, binlog must be enabled on MySQL instances
you use with Vitess.

### Snapshot Capture

When the connector first starts, snapshot mode is enabled. The connector reads all rows of a table in batches via SELECT
with [keyset pagination](https://use-the-index-luke.com/no-offset) by `orderingColumn`, limiting the rows by `batchSize`
and ordering them by the `orderingColumn`. Once all rows in that initial snapshot are read the connector switches into
CDC mode.

This behavior is enabled by default, but can be turned off by adding `"snapshot": false` to the Source configuration.

### Change Data Capture

This connector implements CDC features for Vitess by connecting to a VStream that listens to changes in the configured table. Every detected change is converted into a record and returned in the call to `Read`.

The connector in the CDC mode retrieves all the available shards from Vitess and tracks changes from all of them. If a
reshard occurs, the connector will see the change and will listen for events from the new shards.

Changes made while a [snapshot](#snapshot-capture) runs are captured. Before the first snapshot read the connector
reads the executed GTID set of every shard (`select @@global.gtid_executed`, from the configured `tabletType`) and keeps
it in every snapshot position. When the snapshot is done, CDC starts from that GTID set, not from "now", so every change
made during the snapshot is replayed after it. Delivery is **at least once**: a change the snapshot also read is
delivered twice (once as a snapshot record, once as a change record), so the destination must upsert by key, which the
Vitess destination does.

The binary logs that hold the captured GTID must still exist when CDC starts. Raise `binlog_expire_logs_seconds` above
the duration of the snapshot. If they were purged the source stops with `vitess.source.gtid_unavailable`; it never
continues from a later point.

**The snapshot requires `tabletType: primary`.** VTGate picks a random healthy tablet for every query, and a replica up
to 30 seconds behind still counts as healthy. With a replica or rdonly tablet type the start GTID and the snapshot
batches can come from tablets at different points in the binlog, and changes in between are neither in the snapshot nor
replayed by change capture. `tabletType` defaults to `primary` (an omitted or empty value is `primary`), so a default
configuration is safe. With `snapshot: true` and an explicit `replica` or `rdonly` the source refuses to open and fails
with `vitess.source.snapshot_on_non_primary`. Set `tabletType: primary`, disable the snapshot, or set
`snapshot.allowReplicaLossWindow: true` to accept the loss window; the source then logs a warning at open.

Pipelines with `snapshot: false` (change capture only) are not affected and may use `primary`, `replica` or `rdonly`.
A pipeline that resumes from a change-capture position is not affected either.

Upgrading from v0.1.x:
- The source now validates `address` and `tabletType` (`vitess.source.invalid_address`,
  `vitess.source.invalid_tablet_type`) and applies the `primary` default, which it documented but did not apply.
  `address` accepts what the Go dialer accepts: host names with `_`, IPv6 literals such as `[::1]:15991`, and a port
  from 1 to 65535. `tabletType` goes through the Vitess tablet type enum, so `master` is `primary`.
- A pipeline that snapshots from an explicit `replica` or `rdonly` now fails to open until one of the three options
  above is chosen.
- Where change capture runs: `tabletType` is now resolved case-insensitively. Before, a lower-case `replica` or `rdonly`
  was not recognised, vtgate treated it as unknown and streamed from the primary, while upper-case `REPLICA` streamed
  from a replica. Now both stream from a replica. A pipeline that had `replica` in lower case and relied on that
  moves its change stream from the primary to a replica; a pipeline with upper-case `REPLICA` stays where it was.
- If your vtgate runs with `--default_tablet_type=replica` and the source omitted `tabletType`, snapshot reads came
  from replicas; they now always come from the primary (the default is `primary`). This closes the loss window and adds
  read load to the primary during the snapshot.
- A saved position can hold the GTID `current` for a shard that had no change before the pipeline stopped (v0.1.x
  started change capture at `current`, and vtgate replaces it only for a shard that has sent an event). Resuming from it
  would start that shard at the present and lose its writes made while the source was down, so the source now refuses it
  with `vitess.source.position_current_gtid` (path `position.shard_gtids`). Reset the position with the snapshot on; see
  [Resetting a position](#resetting-a-position). Refs #176. This case comes from reading the vtgate source; it could not
  be reproduced on vttestserver, where one mysqld serves every shard.
- **The source reads ahead by default.** v0.1.x was built on connector SDK v0.12.0, whose source middleware set
  `sdk.batch.size` to `0` when it was unset (passthrough: one `Read` per record). v0.2.x is built on SDK v0.18, where the
  default is `100`: the SDK reads up to 100 records ahead of Conduit. Records read ahead but not yet handed to Conduit are
  dropped when the source stops and read again after a restart, because they were never acknowledged. To read one record
  at a time as before, set `sdk.batch.size: "0"` and `sdk.batch.delay: "0"` on the source. From v0.2.1 (SDK v0.18.5) the
  connector's `Teardown` never runs beside a live `Read` in that mode either: the SDK cancels the read, waits up to 30
  seconds, and fails the teardown with `sdk.source.reader_not_stopped` if it is still running
  ([conduit-connector-sdk#453](https://github.com/ConduitIO/conduit-connector-sdk/issues/453)). v0.2.0 (SDK v0.18.4) could
  call `Teardown` beside a `Read` that ignored context cancellation.

### Transactions and restarts

A transaction that changes several rows of the table is delivered as several records, in order. Only the last record of
a transaction carries the position after the commit; the others carry the position from before it. If the pipeline stops
after some records of a transaction were acknowledged, it resumes before that transaction and delivers it again, so the
acknowledged records of an interrupted transaction can arrive twice (at-least-once). A destination that upserts by key
absorbs this. With `snapshot: false` and no saved position, the source starts at the GTID the primary has executed when it
opens, read the same way as for the snapshot; if that read fails the source stops with
`vitess.source.gtid_capture_failed`.

#### Restart before the first acknowledgement

Conduit saves a source position only when a record is acknowledged. A pipeline that stops before its first
acknowledgement (a destination that fails from the start, a crash, a deploy while the table is quiet) restarts with no
position, and the start point of the earlier run is gone. Starting again from the present would lose changes: with
`snapshot: false` every insert, update and delete made since the first start, and with the snapshot on every delete made
since then (the second snapshot does not see deleted rows). So the source tells a first start from a restart: Conduit
calls the connector's `LifecycleOnCreated` once, when a new connector starts for the first time, and not again on a
restart. An open with no position that did not follow it is refused with `vitess.source.start_position_lost` (path
`snapshot`): there is no saved position and this is not the connector's first start, so the changes made since the first
start cannot be proven delivered.

The source cannot tell a lost start point from two harmless cases, and refuses them too:

- **The first start failed.** Conduit marks the connector as started before the source opens, and keeps the mark when
  the first run fails before any record is acknowledged: the open fails (a wrong `address` or credentials, vtgate
  unreachable), or the open succeeds and the first read fails (a `table` that does not exist). The next start is
  refused, although nothing was delivered. Editing the configuration does not clear it: a changed configuration is an update, not a creation.
- **No record was acknowledged yet.** A pipeline restarted before its table had any change (or before the destination
  acknowledged one) has no saved position and is refused, although nothing was missed.

Both false refusals stay until the source has a durable start point that survives a restart before the first
acknowledgement; that is an open follow-up, [#195](https://github.com/conduitio-labs/conduit-connector-vitess/issues/195).
The Conduit fix for ConduitIO/conduit#3813 (below) does not remove them.

To continue, delete the source connector and create it again; Conduit has no operation that clears only a position. A
new connector has no position and Conduit calls its `LifecycleOnCreated`, so it opens as a first start:

- **Pipeline managed through the API:** stop the pipeline (`conduit pipelines stop <pipeline-id>`; skip this if it is
  already stopped, which it often is after the refusal, and the command then fails with `pipeline not running`), delete
  the connector (`DELETE /v1/connectors/{id}`), create it again (`POST /v1/connectors` with the same `type`, `plugin`,
  `pipeline_id` and `config`; Conduit assigns a new ID), and start the pipeline (`conduit pipelines start
  <pipeline-id>`). Deleting the whole pipeline (`DELETE /v1/pipelines/{id}`) needs its connectors deleted first, so it
  comes to the same thing.
- **Pipeline from a pipeline config file:** give the source connector a new `id` in the file and apply it (restart
  Conduit, or `conduit pipelines apply <file>`). No `--allow-position-reset` is needed: that flag guards dropping a
  *stored* position, and a source refused with `start_position_lost` has none. Keeping the same `id` keeps the connector
  and is refused again.

What the recreated source recovers depends on `snapshot`:

- **Snapshot on (the default):** it re-reads the table, so rows inserted or updated since the first start arrive (rows
  already at the destination arrive again and are upserted by key). Rows deleted upstream in the meantime stay at the
  destination, because no delete is delivered for them.
- **`snapshot: false`:** it starts from the GTID set the primary has executed when it opens. Inserts, updates and deletes
  made before that point are not delivered.

See also [Resetting a position](#resetting-a-position).

Not closed by the connector: Conduit stores that the connector has started within about a second of the first start (its
persister delay), so a Conduit crash inside that window makes the next start look like a first start again, and a
change-capture-only source starts from the present. The fix belongs in Conduit and is tracked in
[ConduitIO/conduit#3813](https://github.com/ConduitIO/conduit/issues/3813) (fix ConduitIO/conduit#3814). It closes only
this window.

Upgrading from v0.2.0: a pipeline that ran on v0.2.0 and never acknowledged a record restarts with no position and is
refused; v0.2.0 would have started again from the present. Reset it deliberately. A pipeline with a saved position is not
affected. Refs #186.

### Positions and upgrading from v0.1.x

Positions carry a `version` (2 from v0.2.0). A snapshot position written by v0.1.x has no start GTID, so the source
cannot tell where CDC must start and refuses it with `vitess.source.position_missing_gtid` instead of starting from
"now". Reset the position with the snapshot on; see [Resetting a position](#resetting-a-position). v0.1.x CDC positions
without `current` are read unchanged.

#### Resetting a position

To reset, stop the pipeline, delete and recreate the source connector so it has no saved position, and start the
pipeline. Conduit has no operation that clears only a position; the API and pipeline-config-file steps are under
[Restart before the first acknowledgement](#restart-before-the-first-acknowledgement). What the source then does depends
on the snapshot setting:

- **Snapshot on (the default): inserts and updates made while the pipeline was stopped are recovered; deletes made in
  that window are not delivered.** With no saved position the source captures the executed GTID set, snapshots the
  table and then starts change capture from that GTID set (`source/iterator/combined.go`, the
  `params.Snapshot && (position == nil || ...)` case). Rows inserted or updated while the pipeline was stopped arrive in
  the snapshot. Rows already at the destination arrive again, which the destination absorbs by upserting by key. Rows
  deleted upstream before the snapshot stay at the destination, because no delete event is delivered for them. The
  snapshot needs `tabletType: primary` (or `snapshot.allowReplicaLossWindow: true`, which accepts a loss window).
- **Snapshot off (`snapshot: false`): every change made while the pipeline was stopped is lost.** With no saved
  position, a change-capture-only source starts at the GTID set executed when it opens (the
  `!params.Snapshot || ...` case). Inserts, updates and deletes made between the stop and that point are never
  delivered. Use it only if you accept that loss.

A change-capture-only source can turn the snapshot on for the reset and leave it on: once a change-capture position is
saved, the source resumes from it and does not snapshot again, whatever `snapshot` says.

Error codes: `vitess.source.position_missing_gtid`, `vitess.source.snapshot_on_non_primary`, `vitess.source.position_current_gtid`, `vitess.source.invalid_address`, `vitess.source.invalid_tablet_type`, `vitess.source.gtid_capture_failed` (the GTID set could not be read
before the snapshot), `vitess.source.gtid_unavailable` (the change stream could not start from the saved GTID), `vitess.source.key_column_missing` (an update without the key column, see [Updates that change the key](#updates-that-change-the-key)), `vitess.source.start_position_lost` (a restart before the first acknowledgement, see [Restart before the first acknowledgement](#restart-before-the-first-acknowledgement)), `vitess.source.composite_primary_key`, `vitess.source.key_column_not_unique`, `vitess.source.ordering_column_not_unique` and `vitess.source.key_uniqueness_unknown` (see [Key handling](#key-handling)).

### Configuration Options

| name             | description                                                                                                                                                                  | required | default                                                   |
| ---------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- | --------------------------------------------------------- |
| `address`        | The address pointed to a VTGate instance.<br />Format: `hostname:port`                                                                                                       | **true** |                                                           |
| `table`          | The name of the table that the connector should read from.                                                                                                                   | **true** |                                                           |
| `keyspace`       | The keyspace specifies a VTGate keyspace.                                                                                                                                    | **true** |                                                           |
| `orderingColumn` | The name of a column that the connector will use for ordering rows. When a snapshot runs it must identify one row (see [Key handling](#key-handling)); Open checks this.  | **true** |                                                           |
| `keyColumn`      | Column name that records should use for their `Key` fields. It must identify one row (see [Key handling](#key-handling)).                                                     | false    | single-column primary key of `table`, or `orderingColumn` if the table has no primary key |
| `username`       | Username of a VTGate user.<br />Required if your VTGate instance has a static authentication enabled.                                                                        | false    |                                                           |
| `password`       | Password of a VTGate user.<br />Required if your VTGate instance has a static authentication enabled.                                                                        | false    |                                                           |
| `tabletType`     | Specifies a VTGate tablet type. Must be `primary` when `snapshot` is on (see above).                                                                                    | false    | `primary`                                                 |
| `columns`        | Comma separated list of column names that should be included in each Record's payload.<br />If the field is not empty it must contain a value of the `orderingColumn` field. | false    | all columns                                               |
| `batchSize`      | Size of rows batch. Min is `1` and max is `100000`.                                                                                                                          | false    | `1000`                                                    |
| `maxRetries`     | The number of reconnect retries the connector will make before giving up if a connection goes down.                                                                          | false    | `3`                                                       |
| `retryTimeout`   | The time period that will be waited between retries.                                                                                                                         | false    | `1`                                                       |
| `snapshot`       | The field determines whether or not the connector will take a snapshot of the entire table before starting CDC mode.                                                         | false    | `true`                                                    |
| `snapshot.allowReplicaLossWindow` | Lets the snapshot run with a `tabletType` other than `primary` and accepts that changes can be lost (see above).                                                    | false    | `false`                                                   |

### Key handling

If the `keyColumn` field is not provided, the connector uses the table's primary key if it has one column, and
`orderingColumn` if the table has no primary key.

The source keys every record by one column and pages the snapshot by one column, so both must identify one row. At
Open the source reads the table's indexes from `information_schema` and its vindexes from the vschema (it does not
trust the configuration) and refuses to start if:

- the primary key has more than one column and `keyColumn` does not name a column that is unique on its own
  (`vitess.source.composite_primary_key`);
- the key column does not identify one row (`vitess.source.key_column_not_unique`);
- a snapshot will run and `orderingColumn` does not identify one row (`vitess.source.ordering_column_not_unique`);
- the table's indexes, shards or vindexes cannot be read, for example because the table does not exist or the user
  lacks the privilege (`vitess.source.key_uniqueness_unknown`).

A column identifies one row when, on every shard of the keyspace (each read at its primary, since a DDL is applied
shard by shard and a replica can lag), it has a `UNIQUE` or `PRIMARY KEY` index on it alone and is `NOT NULL`. In a
sharded keyspace a MySQL unique index holds per shard only, so the column must also be the table's primary vindex
column, with a vindex that agrees with MySQL on which values are equal:

- an integer column (`TINYINT` to `BIGINT`) with vindex `hash`, `numeric` or `reverse_bits` (they compare numbers);
- a `VARBINARY` column, or a `VARCHAR` column with the NO PAD binary collation `utf8mb4_0900_bin`, with vindex
  `binary`, `binary_md5`, `xxhash`, `unicode_loose_md5` or `unicode_loose_xxhash` (they hash bytes).

Anything else is refused in a sharded keyspace: a case- or accent-insensitive collation such as the default
`utf8mb4_0900_ai_ci` (MySQL calls `'a'` and `'A'` equal while the vindex sends them to different shards, so both can be
stored and keyset paging skips one), a PAD SPACE collation, `CHAR` and `BINARY` (padded), and other vindex types (lookup,
`null`, `numeric_static_map`, multi-column). In an unsharded keyspace any collation is accepted: the unique index,
equality and paging all use the column's collation.

The checks also run while the source reads: before every snapshot page, and in change capture before the first row
after a DDL or a schema (FIELD) event for the table. If a column no longer identifies one row, for example because its
unique index was dropped, the source stops with the same code and emits nothing after the schema change, so its
position stays at or before it. The destination re-checks a key column at least once a minute and after a failed write.

Up to v0.2.1 the source accepted these tables and lost data silently: a composite primary key `(a, b)` was keyed by
`a`, so rows `(1, 1)` and `(1, 2)` had the same key and a destination that deletes by key removed both when one was
deleted; and a snapshot paged by a column with repeated values skipped the rows that shared a value across a page
boundary (#198). To use such a table, set `keyColumn` and `orderingColumn` to a column that is unique on its own (add
one if needed). Keying by all the columns of a composite primary key is tracked in #43 and #199.

#### Updates that change the key

An update that changes the value of the key column is delivered as two records: a **delete** of the old key, then a
**create** of the new key (with the new row as its payload). A destination that upserts and deletes by key, such as the
Vitess destination, removes the row under the old key and writes the new one. Before this, such an update was one
`update` record whose key was the new key, and the row under the old key stayed at the destination (#187). An update
that keeps the key is still one `update` record. The values are compared byte for byte, so a change that the column's
collation calls equal (`'a'` to `'A'` under a case-insensitive collation) is also delivered as a delete and a create.

In a sharded keyspace Vitess refuses to update a primary vindex column, so the key can change only in an unsharded
keyspace or when `keyColumn` is not the primary vindex column. If an update has no value for the key column in its row
images, the source cannot tell whether the key changed and stops with `vitess.source.key_column_missing` (path
`keyColumn`); check that `keyColumn` names a column of the table and that the binary log row image is `FULL`.

### Columns

If no column names are provided in the config, then the connector will assume that all columns in the table should be returned.
If columns are changed (renamed, etc.), the connector will see those changes and use the updated columns.

### Known limitations

Changing a table name during a connector update can cause quite unexpected results. Therefore, it's highly not
recommended to do this.

## Destination

The Vitess Destination takes a `record.Record` and parses it into a valid SQL query. The Destination is designed to
handle different payloads and keys. Because of this, each record is individually parsed and upserted.

### Table name

If a record contains a `table` property in its metadata it will be inserted in that table, otherwise it will fall back
to use the table configured in the connector. Thus, a Destination can support multiple tables in a the same connector,
as long as the user has proper access to those tables.

### Key column

The destination deletes with `WHERE <key column> = <value>` and upserts by the key column, so the key column must
identify one row of the target table, as for the source (see [Key handling](#key-handling)). Open checks the configured
`table` and `keyColumn` and fails with `vitess.destination.key_column_not_unique`, or with
`vitess.destination.key_uniqueness_unknown` if the table's indexes cannot be read. A record that names another table
(metadata `vitess.table`) or key column (its key) is checked the same way before its first write, and the write fails
with the same codes. Up to v0.2.1 a delete by one column of a composite primary key removed every row sharing that value.

An upsert by key and a delete by key each run in a transaction that also checks that one row has the key afterwards (a
locking count, or the rows deleted). If the key column's unique index was dropped since it was checked, `INSERT ... ON
DUPLICATE KEY UPDATE` would add a second row, and a delete would remove several; instead the transaction is rolled back
and the write fails with `vitess.destination.duplicate_key_rows`. The destination re-reads the keys at least once a
minute and after any failed write, and refuses further writes once the column is no longer unique.

### Upsert Behavior

If the target table already contains a record with the same key, the Destination will upsert with its current received
values. Since the keys must be unique, this can lead to overwriting and potential data loss, so the keys must be
correctly assigned from the Source.

In case if there is no key, the record will be simply appended.

### Configuration Options

| name           | description                                                                                           | required | default   |
| -------------- | ----------------------------------------------------------------------------------------------------- | -------- | --------- |
| `address`      | The address pointed to a VTGate instance.<br />Format: `hostname:port`                                | **true** |           |
| `table`        | The name of the table that the connector should write to.                                             | **true** |           |
| `keyColumn`    | Column name used to detect if the target table already contains the record.                           | **true** |           |
| `keyspace`     | Specifies a VTGate keyspace.                                                                          | **true** |           |
| `username`     | Username of a VTGate user.<br />Required if your VTGate instance has a static authentication enabled. | false    |           |
| `password`     | Password of a VTGate user.<br />Required if your VTGate instance has a static authentication enabled. | false    |           |
| `tabletType`   | Specifies a VTGate tablet type.                                                                       | false    | `primary` |
| `maxRetries`   | The number of reconnect retries the connector will make before giving up if a connection goes down.   | false    | `3`       |
| `retryTimeout` | The time period that will be waited between retries.                                                  | false    | `1`       |

![scarf pixel](https://static.scarf.sh/a.png?x-pxid=f8ae00ad-a041-4a7e-b038-10fc584267f6)
