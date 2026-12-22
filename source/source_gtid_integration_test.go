// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package source

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-vitess/source/iterator"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"github.com/rs/zerolog"
	"go.uber.org/goleak"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/vtgate/vtgateconn"
)

// Tests for conduit-connector-vitess#163: the CDC start GTID is captured before
// the snapshot reads and travels in the snapshot position. They run against the
// vttestserver of test/docker-compose.yml (VITESS_ADDRESS) and are skipped
// without it, except the position test, which needs no server.

// execSQL runs one statement against vtgate, retrying while the vschema of a
// table that was just created is still loading.
func execSQL(ctx context.Context, t *testing.T, cfg map[string]string, q string) {
	t.Helper()

	conn, err := vtgateconn.DialProtocol(ctx, grpcProtocol, cfg[ConfigAddress])
	if err != nil {
		t.Fatalf("dial vtgate: %v", err)
	}
	defer conn.Close()

	session := conn.Session(
		strings.Join([]string{cfg[ConfigKeyspace], cfg[ConfigTabletType]}, "@"),
		&query.ExecuteOptions{IncludedFields: query.ExecuteOptions_ALL},
	)

	var lastErr error
	// Retry only while the vschema of a table that was just created loads.
	for deadline := time.Now().Add(90 * time.Second); time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		if _, lastErr = session.Execute(ctx, q, nil); lastErr == nil {
			return
		}
		if !strings.Contains(lastErr.Error(), "FAILED_PRECONDITION") {
			break
		}
	}
	t.Fatalf("execute %q: %v", q, lastErr)
}

// execTx runs the statements in one transaction on a single vtgate session.
func execTx(ctx context.Context, t *testing.T, cfg map[string]string, stmts ...string) {
	t.Helper()

	conn, err := vtgateconn.DialProtocol(ctx, grpcProtocol, cfg[ConfigAddress])
	if err != nil {
		t.Fatalf("dial vtgate: %v", err)
	}
	defer conn.Close()

	session := conn.Session(
		strings.Join([]string{cfg[ConfigKeyspace], cfg[ConfigTabletType]}, "@"),
		&query.ExecuteOptions{IncludedFields: query.ExecuteOptions_ALL},
	)
	for _, q := range append(append([]string{"begin"}, stmts...), "commit") {
		if _, err := session.Execute(ctx, q, nil); err != nil {
			t.Fatalf("execute %q: %v", q, err)
		}
	}
}

// waitTableReadable polls until a streaming read of the table, in the shape of
// the snapshot's own query (select * ... order by ... limit), succeeds. A table
// that was just created fails with FAILED_PRECONDITION (the vschema is still
// loading, or "schema tracking required" for select * ... order by); the source's first snapshot read does not retry that, so a test
// that opens the source too early fails for a reason that has nothing to do
// with what it checks.
func waitTableReadable(ctx context.Context, t *testing.T, cfg map[string]string, table string) {
	t.Helper()

	conn, err := vtgateconn.DialProtocol(ctx, grpcProtocol, cfg[ConfigAddress])
	if err != nil {
		t.Fatalf("dial vtgate: %v", err)
	}
	defer conn.Close()

	session := conn.Session(
		strings.Join([]string{cfg[ConfigKeyspace], cfg[ConfigTabletType]}, "@"),
		&query.ExecuteOptions{IncludedFields: query.ExecuteOptions_ALL},
	)

	var lastErr error
	for deadline := time.Now().Add(90 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		var stream sqltypes.ResultStream
		if stream, lastErr = session.StreamExecute(ctx, "select * from "+table+" order by "+cfg[ConfigOrderingColumn]+" asc limit 2", nil); lastErr != nil {
			continue
		}

		for {
			if _, lastErr = stream.Recv(); lastErr != nil {
				break
			}
		}
		if errors.Is(lastErr, io.EOF) {
			return
		}
	}
	t.Fatalf("table %s not readable after 90s: %v", table, lastErr)
}

// seen is a change that reached the test through the source.
type seen struct {
	op   opencdc.Operation
	id   int64
	text string
}

// collect reads from s until every wanted change was seen, or ctx is done.
func collect(ctx context.Context, t *testing.T, s *Source, want ...seen) (got []seen, missing []seen) {
	t.Helper()

	pending := map[seen]bool{}
	for _, w := range want {
		pending[w] = true
	}

	for len(pending) > 0 {
		rec, err := readWithRetry(ctx, t, s, time.Second)
		if err != nil {
			break
		}

		var id struct {
			ID int64 `json:"int_column"`
		}
		_ = json.Unmarshal(rec.Key.Bytes(), &id)

		var after struct {
			Text string `json:"text_column"`
		}
		if rec.Payload.After != nil {
			_ = json.Unmarshal(rec.Payload.After.Bytes(), &after)
		}

		c := seen{op: rec.Operation, id: id.ID, text: after.Text}
		got = append(got, c)
		delete(pending, c)
		// A snapshot record is a create-shaped read of the row; match the
		// operation the test waits for only.
	}

	for w := range pending {
		missing = append(missing, w)
	}

	return got, missing
}

func prepareGTIDTable(ctx context.Context, t *testing.T, cfg map[string]string, table string) {
	t.Helper()
	is := is.New(t)

	// A table left behind by an aborted run.
	_ = clearData(ctx, cfg[ConfigAddress], cfg[ConfigKeyspace], cfg[ConfigTabletType], table)
	is.NoErr(prepareData(ctx, cfg[ConfigAddress], cfg[ConfigKeyspace], cfg[ConfigTabletType], table, true))
	waitTableReadable(ctx, t, cfg, table)
	t.Cleanup(func() {
		_ = clearData(ctx, cfg[ConfigAddress], cfg[ConfigKeyspace], cfg[ConfigTabletType], table)
	})
}

// freshTable returns a table name no earlier run used. A table dropped and
// created again under the same name can pass waitTableReadable on the schema
// vtgate tracked for the dropped one, and the snapshot then fails with
// "VT09015: schema tracking required" once the tracker sees the drop (#191,
// with -count above 1). A new name has no tracked schema to go stale. The
// stop and teardown tests use it; the other GTID tests still reuse their names.
func freshTable(prefix string) string {
	return prefix + "_" + strconv.FormatInt(time.Now().UnixNano(), 36)
}

// Invariant 3: at-least-once. The snapshot is a cursor of separate reads, not
// a consistent read, so a row changed after the cursor passed it is in neither
// the snapshot nor a change stream that starts when the snapshot ends. CDC must
// start from the GTID captured before the first read, so these changes arrive.
//
// guard: gtid-captured-before-snapshot tests=^TestSource_Snapshot_ChangesDuringSnapshotArrive$
func TestSource_Snapshot_ChangesDuringSnapshotArrive(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess (grpcvtgateconn.Dial)
	is := is.New(t)
	ctx := context.Background()
	table := "conduit_gtid_during_snapshot"

	cfg := prepareConfig(t, table)
	cfg[ConfigBatchSize] = "2"
	prepareGTIDTable(ctx, t, cfg, table)

	for id := 1; id <= 6; id++ {
		execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (int_column, text_column) values (%d, 'v%d')", table, id, id))
	}

	// The source config omits tabletType: it defaults to primary (#169), so the
	// snapshot is allowed and reads from the primary.
	srcCfg := make(map[string]string, len(cfg))
	for k, v := range cfg {
		srcCfg[k] = v
	}
	delete(srcCfg, ConfigTabletType)

	s := new(Source)
	is.NoErr(configureSource(ctx, s, srcCfg))
	is.Equal(s.config.TabletType, "primary")
	is.NoErr(openFirstRun(ctx, s))
	t.Cleanup(func() { _ = s.Teardown(ctx) })

	// Writes made after Open and before the first snapshot read: the captured
	// GTID must already be behind them (the capture happens in Open, before the
	// first batch is loaded). A delete of a row the snapshot has not read yet
	// is visible only to a change stream that starts at the captured GTID.
	execSQL(ctx, t, cfg, fmt.Sprintf("update %s set text_column = 'early' where int_column = 4", table))
	execSQL(ctx, t, cfg, fmt.Sprintf("delete from %s where int_column = 6", table))

	// The first batch (rows 1 and 2) is loaded; the cursor is past them.
	first, err := s.Read(ctx)
	is.NoErr(err)
	is.Equal(first.Operation, opencdc.OperationSnapshot)

	// Changes made while the snapshot runs: to a row the cursor passed, to the
	// next one in the loaded batch, and to a row it has not reached.
	execSQL(ctx, t, cfg, fmt.Sprintf("update %s set text_column = 'changed' where int_column = 1", table))
	execSQL(ctx, t, cfg, fmt.Sprintf("delete from %s where int_column = 2", table))
	execSQL(ctx, t, cfg, fmt.Sprintf("delete from %s where int_column = 3", table))

	readCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	_, missing := collect(readCtx, t, s,
		seen{op: opencdc.OperationUpdate, id: 1, text: "changed"},
		seen{op: opencdc.OperationDelete, id: 2},
		seen{op: opencdc.OperationDelete, id: 3},
		seen{op: opencdc.OperationUpdate, id: 4, text: "early"},
		seen{op: opencdc.OperationDelete, id: 6},
	)
	is.Equal(missing, []seen(nil)) // every change made during the snapshot arrives
}

// Invariant 2: positions are crash-safe. Writes made after the snapshot's last
// record but before the first CDC record is acked, and a restart in that window,
// must not lose them: the position the engine holds is the last snapshot
// position, and it carries the start GTID.
//
// guard: gtid-in-snapshot-position tests=^TestSource_RestartAfterSwitchBeforeFirstCDCAck$
func TestSource_RestartAfterSwitchBeforeFirstCDCAck(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess (grpcvtgateconn.Dial)
	is := is.New(t)
	ctx := context.Background()
	table := "conduit_gtid_restart_after_switch"

	cfg := prepareConfig(t, table)
	prepareGTIDTable(ctx, t, cfg, table)

	for id := 1; id <= 3; id++ {
		execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (int_column, text_column) values (%d, 'v%d')", table, id, id))
	}

	s1 := new(Source)
	is.NoErr(configureSource(ctx, s1, cfg))
	is.NoErr(openFirstRun(ctx, s1))

	var last opencdc.Record
	for range 3 {
		rec, err := s1.Read(ctx)
		is.NoErr(err)
		is.Equal(rec.Operation, opencdc.OperationSnapshot)
		last = rec
	}

	// A write after the last snapshot record, before the switch to CDC.
	execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (int_column, text_column) values (50, 'before-switch')", table))

	// This read switches to CDC; nothing from CDC is acked yet.
	_, err := s1.Read(ctx)
	if err != nil && !errors.Is(err, sdk.ErrBackoffRetry) {
		t.Fatalf("read that switches to CDC: %v", err)
	}
	// err == nil: a change already streamed in; it is not acked either.
	is.NoErr(s1.Teardown(ctx))

	// And one after the switch, while the source is down.
	execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (int_column, text_column) values (51, 'while-down')", table))

	// Restart from the last acked position: the last snapshot record's.
	s2 := new(Source)
	is.NoErr(configureSource(ctx, s2, cfg))
	is.NoErr(s2.Open(ctx, last.Position))
	t.Cleanup(func() { _ = s2.Teardown(ctx) })

	readCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	_, missing := collect(readCtx, t, s2,
		seen{op: opencdc.OperationCreate, id: 50, text: "before-switch"},
		seen{op: opencdc.OperationCreate, id: 51, text: "while-down"},
	)
	is.Equal(missing, []seen(nil))
}

// Position upgrade. A snapshot position written by v0.1.x has no start GTID:
// it was made after CDC would have started from "now". Resuming it would lose
// the writes made during that snapshot, so the source refuses it with a coded
// error (invariants 2 and 3) instead of starting CDC from "now". A v0.1.x CDC
// position carries real GTIDs and is read as before.
//
// guard: position-missing-gtid-fails-closed tests=^TestSource_Open_LegacySnapshotPositionFailsClosed$
func TestSource_Open_LegacySnapshotPositionFailsClosed(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	cfg := map[string]string{
		ConfigAddress:        "localhost:1", // never dialed: the position is refused first
		ConfigTable:          "t",
		ConfigKeyspace:       "test",
		ConfigTabletType:     "primary",
		ConfigOrderingColumn: "int_column",
		ConfigKeyColumn:      "int_column",
		ConfigMaxRetries:     "0",
	}

	tests := []struct {
		name     string
		position string
		wantCode string
	}{
		{
			name:     "v0.1.x snapshot position",
			position: `{"mode":"snapshot","keyspace":"test","last_processed_element_value":3}`,
			wantCode: iterator.CodePositionMissingGTID,
		},
		{
			name:     "v0.1.x snapshot position, empty gtids",
			position: `{"mode":"snapshot","keyspace":"test","last_processed_element_value":3,"shard_gtids":[]}`,
			wantCode: iterator.CodePositionMissingGTID,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			is := is.New(t)

			s := new(Source)
			is.NoErr(configureSource(ctx, s, cfg))

			err := s.Open(ctx, opencdc.Position(tc.position))
			is.True(err != nil)
			is.Equal(iterator.CodeOf(err), tc.wantCode)
			// The message names the fix.
			is.True(strings.Contains(err.Error(), "restart the snapshot"))
		})
	}
}

// Invariant 3: every row of a transaction is delivered (#171). The change
// stream emits one ROW event per statement; only the last one used to be kept.
// The transaction mixes a multi-row insert, an update and a delete, all of which
// must arrive.
//
// guard: cdc-keeps-all-row-events tests=^TestSource_CDC_MultiStatementTransaction$
func TestSource_CDC_MultiStatementTransaction(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess (grpcvtgateconn.Dial)
	is := is.New(t)
	ctx := context.Background()
	table := "conduit_cdc_multi_statement_tx"

	cfg := prepareConfig(t, table)
	cfg[ConfigSnapshot] = "false"
	prepareGTIDTable(ctx, t, cfg, table)

	s := new(Source)
	is.NoErr(configureSource(ctx, s, cfg))
	is.NoErr(openFirstRun(ctx, s))
	t.Cleanup(func() { _ = s.Teardown(ctx) })

	readCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	// Sentinels prove the stream is running before the transaction starts. A
	// stream started at "current" can begin after the first one is written, so
	// write another until one arrives.
	var ready bool
	for id := 1000; id < 1020 && !ready; id++ {
		execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (int_column, text_column) values (%d, 'sentinel')", table, id))

		sentinelCtx, cancelSentinel := context.WithTimeout(readCtx, 5*time.Second)
		_, missing := collect(sentinelCtx, t, s, seen{op: opencdc.OperationCreate, id: int64(id), text: "sentinel"})
		cancelSentinel()
		ready = len(missing) == 0
	}
	is.True(ready) // the change stream is running

	execTx(ctx, t, cfg,
		fmt.Sprintf("insert into %s (int_column, text_column) values (101, 'a'), (102, 'b'), (103, 'c')", table),
		fmt.Sprintf("insert into %s (int_column, text_column) values (104, 'd')", table),
		fmt.Sprintf("update %s set text_column = 'a2' where int_column = 101", table),
		fmt.Sprintf("delete from %s where int_column = 102", table),
	)

	_, missing := collect(readCtx, t, s,
		seen{op: opencdc.OperationCreate, id: 101, text: "a"},
		seen{op: opencdc.OperationCreate, id: 102, text: "b"},
		seen{op: opencdc.OperationCreate, id: 103, text: "c"},
		seen{op: opencdc.OperationCreate, id: 104, text: "d"},
		seen{op: opencdc.OperationUpdate, id: 101, text: "a2"},
		seen{op: opencdc.OperationDelete, id: 102},
	)
	is.Equal(missing, []seen(nil)) // every statement of the transaction arrives
}

// Invariant 2 and 3: a restart after only the first record of a transaction was
// acked must not skip the rest of it (#172). Every record of a transaction used
// to carry the GTID after the commit, so the position of the first record
// already pointed past the whole transaction. The source is "killed" after the
// first record: it is torn down with the other records unread, then reopened
// from the first record's position. All three rows must arrive: the acked first
// record is replayed (at-least-once). The transaction is the first one after the
// start, which also covers a change-only start: it begins at an explicit GTID,
// not at "current".
//
// guard: cdc-partial-ack-resumes-before-transaction tests=^TestSource_CDC_RestartAfterPartialTransactionAck$
func TestSource_CDC_RestartAfterPartialTransactionAck(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess (grpcvtgateconn.Dial)
	is := is.New(t)
	ctx := context.Background()
	table := "conduit_cdc_partial_tx_ack"

	cfg := prepareConfig(t, table)
	cfg[ConfigSnapshot] = "false"
	prepareGTIDTable(ctx, t, cfg, table)

	s := new(Source)
	is.NoErr(configureSource(ctx, s, cfg))
	is.NoErr(openFirstRun(ctx, s))

	// The transaction is the first change after Open, with no sentinel before
	// it, and is written right away; the start GTID was captured in Open, so
	// it is replayed even if the stream starts later.
	execTx(ctx, t, cfg,
		fmt.Sprintf("insert into %s (int_column, text_column) values (201, 'a'), (202, 'b')", table),
		fmt.Sprintf("insert into %s (int_column, text_column) values (203, 'c')", table),
	)

	readCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	first, err := readWithRetry(readCtx, t, s, time.Second)
	is.NoErr(err)
	is.Equal(first.Operation, opencdc.OperationCreate)
	is.NoErr(s.Ack(ctx, first.Position)) // only the first record is acked

	is.NoErr(s.Teardown(ctx)) // the kill: the other records were never acked

	// Reopen from the acked position.
	s2 := new(Source)
	is.NoErr(configureSource(ctx, s2, cfg))
	is.NoErr(s2.Open(ctx, first.Position))
	t.Cleanup(func() { _ = s2.Teardown(ctx) })

	_, missing := collect(readCtx, t, s2,
		seen{op: opencdc.OperationCreate, id: 201, text: "a"},
		seen{op: opencdc.OperationCreate, id: 202, text: "b"},
		seen{op: opencdc.OperationCreate, id: 203, text: "c"},
	)
	// The acked record 201 is replayed too: the restart resumes before the
	// transaction, so all three arrive.
	is.Equal(missing, []seen(nil))
}

// Invariant 3: a saved position that holds the GTID "current" for a shard is
// refused (#176). v0.1.x started change capture at "current", and vtgate
// replaces it only for a shard that has sent an event, so a quiet shard keeps it
// in the saved position; resuming would start that shard at the present.
//
// guard: position-current-gtid-fails-closed tests=^TestSource_Open_CurrentGTIDPositionFailsClosed$
func TestSource_Open_CurrentGTIDPositionFailsClosed(t *testing.T) {
	t.Parallel()
	is := is.New(t)
	ctx := context.Background()

	cfg := map[string]string{
		ConfigAddress:        "localhost:1", // never dialed: the position is refused first
		ConfigTable:          "t",
		ConfigKeyspace:       "test",
		ConfigTabletType:     "primary",
		ConfigOrderingColumn: "int_column",
		ConfigKeyColumn:      "int_column",
		ConfigMaxRetries:     "0",
	}

	s := new(Source)
	is.NoErr(configureSource(ctx, s, cfg))

	// A v0.1.x CDC position: no version, one shard has a real GTID and one
	// never had an event.
	// A short deadline: without the refusal Open would try to dial the
	// unreachable address, and the test must fail by assertion, not by hanging.
	openCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	err := s.Open(openCtx, opencdc.Position(`{"mode":"cdc","keyspace":"test","shard_gtids":[`+
		`{"keyspace":"test","shard":"-80","gtid":"MySQL56/aaaa:1-10"},`+
		`{"keyspace":"test","shard":"80-","gtid":"current"}]}`))
	is.True(err != nil)
	is.Equal(iterator.CodeOf(err), iterator.CodePositionCurrentGTID)
	is.True(strings.Contains(err.Error(), "80-"))
}

// Invariant 3: a single ROW event that carries several rows of one shard is
// delivered whole. Rows 201, 202 and 203 hash to the same shard (checked below
// against the shard map), so the multi-row update is one event with three row
// changes, which the multi-statement test cannot show (its rows are on three
// shards).
//
// guard: cdc-keeps-all-row-events tests=^TestSource_CDC_MultiRowEventOnOneShard$
func TestSource_CDC_MultiRowEventOnOneShard(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess (grpcvtgateconn.Dial)
	is := is.New(t)
	ctx := context.Background()
	table := "conduit_cdc_multi_row_one_shard"

	cfg := prepareConfig(t, table)
	cfg[ConfigSnapshot] = "false"
	prepareGTIDTable(ctx, t, cfg, table)

	execSQL(ctx, t, cfg, fmt.Sprintf(
		"insert into %s (int_column, text_column) values (201, 'a'), (202, 'b'), (203, 'c')", table))
	// The shard map: all three rows are on shard -40.
	is.Equal(rowsOnShard(ctx, t, cfg, "-40", table, "int_column in (201, 202, 203)"), 3)

	s := new(Source)
	is.NoErr(configureSource(ctx, s, cfg))
	is.NoErr(openFirstRun(ctx, s))
	t.Cleanup(func() { _ = s.Teardown(ctx) })

	// The three-row update is one ROW event; the second statement, on the same
	// shard, follows it, so the multi-row event is not the last one of the
	// transaction and a listener that keeps only the last event drops it.
	execTx(ctx, t, cfg,
		fmt.Sprintf("update %s set text_column = 'x' where int_column in (201, 202, 203)", table),
		fmt.Sprintf("update %s set text_column = 'y' where int_column = 201", table))

	readCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	_, missing := collect(readCtx, t, s,
		seen{op: opencdc.OperationUpdate, id: 201, text: "x"},
		seen{op: opencdc.OperationUpdate, id: 202, text: "x"},
		seen{op: opencdc.OperationUpdate, id: 203, text: "x"},
		seen{op: opencdc.OperationUpdate, id: 201, text: "y"},
	)
	is.Equal(missing, []seen(nil))
}

// rowsOnShard counts the rows of table that match where on one shard.
func rowsOnShard(ctx context.Context, t *testing.T, cfg map[string]string, shard, table, where string) int {
	t.Helper()

	conn, err := vtgateconn.DialProtocol(ctx, grpcProtocol, cfg[ConfigAddress])
	if err != nil {
		t.Fatalf("dial vtgate: %v", err)
	}
	defer conn.Close()

	session := conn.Session(fmt.Sprintf("%s:%s@primary", cfg[ConfigKeyspace], shard), nil)
	res, err := session.Execute(ctx, fmt.Sprintf("select count(*) from %s where %s", table, where), nil)
	if err != nil {
		t.Fatalf("count on shard %s: %v", shard, err)
	}

	n, err := res.Rows[0][0].ToInt()
	if err != nil {
		t.Fatal(err)
	}

	return n
}

// phaseSpy wraps the source's iterator and counts the snapshot records it hands
// out, and how many it had handed out when Stop ran. While the snapshot is
// still running, that number is below the table's size.
type phaseSpy struct {
	Iterator

	snapshots  atomic.Int64
	atStop     atomic.Int64
	stopCalled atomic.Bool
}

func (p *phaseSpy) Next(ctx context.Context) (opencdc.Record, error) {
	rec, err := p.Iterator.Next(ctx)
	if err == nil && rec.Operation == opencdc.OperationSnapshot {
		p.snapshots.Add(1)
	}

	return rec, err
}

func (p *phaseSpy) Stop(ctx context.Context) error {
	p.atStop.Store(p.snapshots.Load())
	p.stopCalled.Store(true)

	return p.Iterator.Stop(ctx)
}

// Invariant 7: Teardown ends the source promptly and leaks nothing, in both
// phases. Since SDK v0.18.4 the context given to Open is cancelled at Teardown,
// and a Read that does not return gets sdk.source.reader_not_stopped after 30s
// and the connector's Teardown is skipped. The source runs behind the SDK's real
// middleware (batch read-ahead included), reads while Teardown happens, and the
// goroutines it started must be gone afterwards. The snapshot subtest has a
// table far larger than it can read before Teardown (batch size 1) and tears
// down right after the first record, and checks through a spy that the snapshot
// was still running when Stop ran.
//
// guard: cdc-listener-ends-on-context-cancel tests=^TestSource_Teardown_EndsPromptlyAndLeaksNothing$
func TestSource_Teardown_EndsPromptlyAndLeaksNothing(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess (grpcvtgateconn.Dial)
	for _, phase := range []string{"snapshot", "cdc"} { //nolint:paralleltest // see above
		t.Run(phase, func(t *testing.T) {
			is := is.New(t)
			ctx := context.Background()
			table := freshTable("conduit_teardown_" + phase)

			rows := 20
			if phase == "snapshot" {
				rows = 3000
			}

			cfg := prepareConfig(t, table)
			cfg[ConfigBatchSize] = "2"
			if phase == "snapshot" {
				cfg[ConfigBatchSize] = "1"
			}
			cfg[ConfigSnapshot] = fmt.Sprint(phase == "snapshot")
			prepareGTIDTable(ctx, t, cfg, table)

			var values []string
			for id := 1; id <= rows; id++ {
				values = append(values, fmt.Sprintf("(%d, 'v')", id))
			}
			execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (int_column, text_column) values %s",
				table, strings.Join(values, ",")))

			defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

			spy := &phaseSpy{}
			inner := &Source{wrapIterator: func(it Iterator) Iterator {
				spy.Iterator = it

				return spy
			}}
			src := sdk.SourceWithMiddleware(inner)
			is.NoErr(configureSource(ctx, src, cfg))
			is.NoErr(openFirstRun(ctx, src))

			// Reads in flight, as the engine does.
			readCtx, cancelRead := context.WithCancel(ctx)
			first := make(chan struct{})
			var firstOnce sync.Once
			readDone := make(chan struct{})
			go func() {
				defer close(readDone)
				for readCtx.Err() == nil {
					recs, err := src.ReadN(readCtx, 1)
					if len(recs) > 0 {
						firstOnce.Do(func() { close(first) })
					}
					if err != nil && !errors.Is(err, sdk.ErrBackoffRetry) {
						return
					}
				}
			}()

			if phase == "cdc" {
				execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (int_column, text_column) values (5000, 'live')", table))
				time.Sleep(time.Second)
			} else {
				select { // tear down right after the first record
				case <-first:
				case <-time.After(60 * time.Second):
					t.Fatal("no snapshot record arrived")
				}
			}

			start := time.Now()
			is.NoErr(src.Teardown(ctx)) // not sdk.source.reader_not_stopped
			is.True(time.Since(start) < 10*time.Second)

			is.True(spy.stopCalled.Load())
			if phase == "snapshot" {
				// Still in the snapshot when Stop ran: some records, not all.
				is.True(spy.atStop.Load() >= 1)
				is.True(spy.atStop.Load() < int64(rows))
				t.Logf("snapshot records handed out when Stop ran: %d of %d", spy.atStop.Load(), rows)
			}

			cancelRead()
			<-readDone
		})
	}
}

// Regression test for #178. With sdk.batch.size 0 (passthrough) the SDK calls Read on a
// context that it cancels at Stop, and the CDC stream opened at the
// snapshot-to-CDC switch lives on that context. After Stop the buffered records
// drain and HasNext fails; the SDK treats only context.Canceled as a clean stop
// (conduit-connector-sdk source.go runRead), so the failure must carry it or the
// connector is reported as errored. The drain must still deliver every buffered
// record first (invariant 3).
//
// The guard behind it, stop-error-is-context-canceled, is marked at its
// enforcement site (iterator.cdc.reportStopped) and its unit test
// (TestCDC_StopReasonDecidesWhetherItIsClean); this test is the end-to-end check.
func TestSource_Stop_PassthroughModeEndsCleanly(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess (grpcvtgateconn.Dial)
	is := is.New(t)
	ctx := context.Background()
	table := freshTable("conduit_stop_passthrough")

	cfg := prepareConfig(t, table)
	cfg[ConfigBatchSize] = "2"
	cfg["sdk.batch.size"] = "0"
	cfg["sdk.batch.delay"] = "0"
	prepareGTIDTable(ctx, t, cfg, table)
	execSQL(ctx, t, cfg, fmt.Sprintf(
		"insert into %s (int_column, text_column) values (1, 'a'), (2, 'b'), (3, 'c')", table))

	src := NewSource()
	is.NoErr(configureSource(ctx, src, cfg))
	is.NoErr(openFirstRun(ctx, src))
	t.Cleanup(func() { _ = src.Teardown(ctx) })

	// What the SDK's runRead does: one context for every Read, cancelled at Stop.
	readCtx, stop := context.WithCancel(ctx)
	defer stop()

	next := func() (opencdc.Record, error) {
		for range 600 {
			// In passthrough mode ReadN is unimplemented and the SDK falls
			// back to Read, on the same context every time.
			rec, err := src.Read(readCtx)
			switch {
			case errors.Is(err, sdk.ErrBackoffRetry):
				time.Sleep(50 * time.Millisecond)

				continue
			case err != nil:
				return opencdc.Record{}, err
			default:
				return rec, nil
			}
		}

		return opencdc.Record{}, errors.New("no record")
	}

	// The snapshot, then the switch to CDC: a create record proves it. A row
	// written during the snapshot can show up in both (at-least-once).
	for i := 0; i < 3; i++ {
		rec, err := next()
		is.NoErr(err)
		is.Equal(rec.Operation, opencdc.OperationSnapshot)
	}
	execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (int_column, text_column) values (4, 'live')", table))
	for {
		rec, err := next()
		is.NoErr(err)
		if rec.Operation == opencdc.OperationCreate {
			break
		}
	}

	// Records buffered in the CDC iterator at the moment of Stop.
	var buffered []string
	for id := 10; id < 20; id++ {
		buffered = append(buffered, fmt.Sprintf("(%d, 'buffered')", id))
	}
	execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (int_column, text_column) values %s",
		table, strings.Join(buffered, ",")))
	time.Sleep(2 * time.Second) // the listener has queued them

	stop() // Stop

	// Drain: the buffered records first, then the failure.
	drained := 0
	var drainErr error
	for range 200 {
		if _, drainErr = src.Read(readCtx); drainErr == nil {
			drained++

			continue
		}
		if errors.Is(drainErr, sdk.ErrBackoffRetry) {
			continue
		}

		break
	}

	is.Equal(drained, 10) // nothing buffered is lost
	is.True(drainErr != nil)
	// A clean stop for the SDK: it only treats context.Canceled as one.
	is.True(errors.Is(drainErr, context.Canceled))
	// Still a stop for this connector.
	is.True(errors.Is(drainErr, iterator.ErrStopped))
}

// Passthrough mode, Stop during the snapshot: the read in flight is a gRPC call
// that the cancellation interrupts. Its status error does not unwrap to
// context.Canceled, so Read marks it (#178).
func TestSource_Stop_PassthroughModeDuringSnapshotEndsCleanly(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess (grpcvtgateconn.Dial)
	is := is.New(t)
	ctx := context.Background()
	table := freshTable("conduit_stop_passthrough_snapshot")

	cfg := prepareConfig(t, table)
	cfg[ConfigBatchSize] = "1"
	cfg["sdk.batch.size"] = "0"
	cfg["sdk.batch.delay"] = "0"
	prepareGTIDTable(ctx, t, cfg, table)

	var values []string
	for id := 1; id <= 3000; id++ {
		values = append(values, fmt.Sprintf("(%d, 'v')", id))
	}
	execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (int_column, text_column) values %s", table, strings.Join(values, ",")))

	src := NewSource()
	is.NoErr(configureSource(ctx, src, cfg))
	is.NoErr(openFirstRun(ctx, src))
	t.Cleanup(func() { _ = src.Teardown(ctx) })

	// A logger on the Read context: a stop is not a fault, so it must not log a
	// Warn. The interrupted StreamExecute fails with gRPC Canceled.
	var logs syncBuffer

	readCtx, stop := context.WithCancel(zerolog.New(&logs).WithContext(ctx))
	defer stop()

	_, err := src.Read(readCtx)
	is.NoErr(err)

	stop()

	// Reads on the cancelled context end with a clean-stop error (a buffered
	// record may come first).
	var readErr error
	for range 100 {
		if _, readErr = src.Read(readCtx); readErr != nil && !errors.Is(readErr, sdk.ErrBackoffRetry) {
			break
		}
	}
	is.True(readErr != nil)
	is.True(errors.Is(readErr, context.Canceled))
	t.Logf("read error after the stop: %v", readErr)
	is.Equal(strings.Count(logs.String(), `"level":"warn"`), 0) // a stop logs nothing
}

// syncBuffer is a bytes.Buffer that is safe to log into from any goroutine.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// Default batching, for contrast (#178): the read-ahead runs on the Open
// context, which is cancelled only at Teardown, so the stream outlives a Stop of
// the read loop and Teardown ends it. The test checks that Teardown returns
// without error and without leaking goroutines (goleak), after a snapshot and
// the switch into CDC. It asserts nothing about reads after Teardown: those may
// return any of several errors, and an assertion loose enough to pass them all
// checks nothing.
func TestSource_Stop_DefaultBatchingIsUnchanged(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess (grpcvtgateconn.Dial)
	is := is.New(t)
	ctx := context.Background()
	table := freshTable("conduit_stop_default_batching")

	cfg := prepareConfig(t, table)
	cfg[ConfigBatchSize] = "2"
	prepareGTIDTable(ctx, t, cfg, table)
	execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (int_column, text_column) values (1, 'a'), (2, 'b'), (3, 'c')", table))

	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

	src := NewSource()
	is.NoErr(configureSource(ctx, src, cfg))
	is.NoErr(openFirstRun(ctx, src))

	readCtx, stop := context.WithCancel(ctx)
	defer stop()

	// Through the snapshot and the switch into CDC.
	execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (int_column, text_column) values (4, 'live')", table))
	sawCDC := false
	for i := 0; i < 200 && !sawCDC; i++ {
		recs, err := src.ReadN(readCtx, 10)
		if err != nil && !errors.Is(err, sdk.ErrBackoffRetry) {
			t.Fatalf("read: %v", err)
		}
		for _, r := range recs {
			sawCDC = sawCDC || r.Operation == opencdc.OperationCreate
		}
		time.Sleep(20 * time.Millisecond)
	}
	is.True(sawCDC)

	stop() // Stop of the read loop, then Teardown, as the engine does
	is.NoErr(src.Teardown(ctx))
}
