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

package iterator

import (
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
	"vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/query"
)

func updateEventOf(changes ...*binlogdata.RowChange) *binlogdata.VEvent {
	return &binlogdata.VEvent{Type: binlogdata.VEventType_ROW, RowEvent: &binlogdata.RowEvent{RowChanges: changes}}
}

func update(beforeID, beforeText, afterID, afterText *string) *binlogdata.RowChange {
	return &binlogdata.RowChange{Before: vitessRow(beforeID, beforeText), After: vitessRow(afterID, afterText)}
}

// recordShape is what the test checks of a record: its operation, key, and
// the GTID its position resumes from.
type recordShape struct {
	op   opencdc.Operation
	key  any
	gtid string
}

func shapesOf(t *testing.T, recs []opencdc.Record) []recordShape {
	t.Helper()

	shapes := make([]recordShape, 0, len(recs))
	for _, r := range recs {
		pos, err := ParsePosition(r.Position)
		if err != nil {
			t.Fatalf("parse position: %v", err)
		}
		shapes = append(shapes, recordShape{
			op:   r.Operation,
			key:  r.Key.(opencdc.StructuredData)["int_column"],
			gtid: pos.ShardGtids[0].GetGtid(),
		})
	}

	return shapes
}

// Invariant 6 (#187): an update that changes the key column is emitted as a
// delete of the old key followed by a create of the new key, so a destination
// that upserts by key removes the row under the old key. The delete is never
// the last record of its transaction: it resumes from the GTID before the
// transaction, so a restart after acking only the delete replays the create.
//
// guard: key-change-emits-delete-of-old-key tests=^(TestCDC_KeyChangingUpdateDeletesTheOldKey|TestSource_CDC_KeyChangeRemovesTheOldRow)$
func TestCDC_KeyChangingUpdateDeletesTheOldKey(t *testing.T) {
	t.Parallel()

	const pre, post = "MySQL56/u:1-1", "MySQL56/u:1-2"

	tests := []struct {
		name string
		rows []*binlogdata.VEvent
		want []recordShape
		// final is the keys the source table holds after the transaction.
		final []any
	}{
		{
			name: "a key-changing update is a delete of the old key, then a create of the new one",
			rows: []*binlogdata.VEvent{updateEventOf(update(strp("1"), strp("a"), strp("1001"), strp("a")))},
			want: []recordShape{
				{op: opencdc.OperationDelete, key: int64(1), gtid: pre},
				{op: opencdc.OperationCreate, key: int64(1001), gtid: post},
			},
			final: []any{int64(1001)},
		},
		{
			name: "an update that keeps the key is one update record",
			rows: []*binlogdata.VEvent{updateEventOf(update(strp("1"), strp("a"), strp("1"), strp("b")))},
			want: []recordShape{
				{op: opencdc.OperationUpdate, key: int64(1), gtid: post},
			},
			final: []any{int64(1)},
		},
		{
			name: "a key change in the middle of a transaction keeps the order of the other rows",
			rows: []*binlogdata.VEvent{
				rowEventOf("5"),
				updateEventOf(
					update(strp("1"), strp("a"), strp("1001"), strp("a")),
					update(strp("2"), strp("b"), strp("2"), strp("c")),
				),
				rowEventOf("6"),
			},
			want: []recordShape{
				{op: opencdc.OperationCreate, key: int64(5), gtid: pre},
				{op: opencdc.OperationDelete, key: int64(1), gtid: pre},
				{op: opencdc.OperationCreate, key: int64(1001), gtid: pre},
				{op: opencdc.OperationUpdate, key: int64(2), gtid: pre},
				{op: opencdc.OperationCreate, key: int64(6), gtid: post},
			},
			final: []any{int64(5), int64(1001), int64(2), int64(6)},
		},
		{
			name: "keys swapped in one transaction leave no row under a stale key",
			rows: []*binlogdata.VEvent{updateEventOf(
				update(strp("1"), strp("a"), strp("3"), strp("a")),
				update(strp("2"), strp("b"), strp("1"), strp("b")),
				update(strp("3"), strp("a"), strp("2"), strp("a")),
			)},
			want: []recordShape{
				{op: opencdc.OperationDelete, key: int64(1), gtid: pre},
				{op: opencdc.OperationCreate, key: int64(3), gtid: pre},
				{op: opencdc.OperationDelete, key: int64(2), gtid: pre},
				{op: opencdc.OperationCreate, key: int64(1), gtid: pre},
				{op: opencdc.OperationDelete, key: int64(3), gtid: pre},
				{op: opencdc.OperationCreate, key: int64(2), gtid: post},
			},
			final: []any{int64(1), int64(2)},
		},
		{
			name: "a key that changes from NULL is a key change",
			rows: []*binlogdata.VEvent{updateEventOf(update(nil, strp("a"), strp("7"), strp("a")))},
			want: []recordShape{
				{op: opencdc.OperationDelete, key: nil, gtid: pre},
				{op: opencdc.OperationCreate, key: int64(7), gtid: post},
			},
			final: []any{int64(7)},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			is := is.New(t)

			batch := append([]*binlogdata.VEvent{fieldEvent()}, tc.rows...)
			recs := drainCDC(t, append(batch, vgtidEvent(post)))

			is.Equal(shapesOf(t, recs), tc.want)

			// Every record keeps a distinct position (Conduit refuses two
			// records with the same one).
			seen := map[string]bool{}
			for _, r := range recs {
				is.True(!seen[string(r.Position)])
				seen[string(r.Position)] = true
			}

			// Applied in order by a destination that upserts by key, the
			// records leave exactly the rows the source table has.
			dest := map[any]bool{}
			for _, r := range recs {
				k := r.Key.(opencdc.StructuredData)["int_column"]
				dest[k] = r.Operation != opencdc.OperationDelete
			}
			var live []any
			for k, ok := range dest {
				if ok {
					live = append(live, k)
				}
			}
			is.Equal(len(live), len(tc.final))
			for _, k := range tc.final {
				is.True(dest[k])
			}
		})
	}
}

// Fail closed: an update whose row images have no value for the key column
// cannot be checked for a key change, so the stream stops with a coded error
// instead of emitting a record that may leave a stale row.
//
// guard: key-change-undecidable-fails-closed tests=^TestCDC_KeyChangeWithoutKeyColumnFailsClosed$
func TestCDC_KeyChangeWithoutKeyColumnFailsClosed(t *testing.T) {
	t.Parallel()
	is := is.New(t)

	c := &cdc{
		table:          "users",
		keyColumn:      "id", // not in the fields below
		orderingColumn: "int_column",
		position:       &Position{Mode: ModeCDC, Keyspace: "test", ShardGtids: []*binlogdata.ShardGtid{{Keyspace: "test", Shard: "0", Gtid: "MySQL56/u:1-1"}}},
		records:        make(chan opencdc.Record, 10),
	}
	fields := []*query.Field{{Name: "int_column", Type: query.Type_INT32}, {Name: "text_column", Type: query.Type_TEXT}}

	err := c.processTransaction(
		[]pendingRow{{event: updateEventOf(update(strp("1"), strp("a"), strp("2"), strp("a"))), fields: fields}},
		[]*binlogdata.ShardGtid{{Keyspace: "test", Shard: "0", Gtid: "MySQL56/u:1-2"}},
	)

	is.Equal(CodeOf(err), CodeKeyColumnMissing)
	is.Equal(len(c.records), 0) // nothing of the transaction was emitted
}
