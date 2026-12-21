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
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
	"vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/query"
)

// batchReader returns the given Recv batches in order, then io.EOF.
type batchReader struct{ batches [][]*binlogdata.VEvent }

func (b *batchReader) Recv() ([]*binlogdata.VEvent, error) {
	if len(b.batches) == 0 {
		return nil, io.EOF
	}
	next := b.batches[0]
	b.batches = b.batches[1:]

	return next, nil
}

func fieldEvent() *binlogdata.VEvent {
	return &binlogdata.VEvent{Type: binlogdata.VEventType_FIELD, FieldEvent: &binlogdata.FieldEvent{
		Fields: []*query.Field{{Name: "int_column", Type: query.Type_INT32}, {Name: "text_column", Type: query.Type_TEXT}},
	}}
}

// rowEventOf is one ROW event with an insert per id.
func rowEventOf(ids ...string) *binlogdata.VEvent {
	re := &binlogdata.RowEvent{}
	for _, id := range ids {
		re.RowChanges = append(re.RowChanges, &binlogdata.RowChange{After: vitessRow(strp(id), strp("v"+id))})
	}

	return &binlogdata.VEvent{Type: binlogdata.VEventType_ROW, RowEvent: re}
}

func vgtidEvent(gtid string) *binlogdata.VEvent {
	return &binlogdata.VEvent{Type: binlogdata.VEventType_VGTID, Vgtid: &binlogdata.VGtid{
		ShardGtids: []*binlogdata.ShardGtid{{Keyspace: "test", Shard: "0", Gtid: gtid}},
	}}
}

func drainCDC(t *testing.T, batches ...[]*binlogdata.VEvent) []opencdc.Record {
	t.Helper()

	c := &cdc{
		reader:         &batchReader{batches: batches},
		table:          "users",
		keyColumn:      "int_column",
		orderingColumn: "int_column",
		position:       &Position{Mode: ModeCDC, Keyspace: "test", ShardGtids: []*binlogdata.ShardGtid{{Keyspace: "test", Shard: "0", Gtid: "MySQL56/u:1-1"}}},
		records:        make(chan opencdc.Record, 100),
		errCh:          make(chan error, 1),
		stopCh:         make(chan struct{}, 1),
	}
	c.listen(context.Background()) // returns when the reader hits io.EOF

	close(c.records)
	var recs []opencdc.Record
	for r := range c.records {
		recs = append(recs, r)
	}

	return recs
}

func keysOf(recs []opencdc.Record) []int64 {
	keys := make([]int64, 0, len(recs))
	for _, r := range recs {
		keys = append(keys, r.Key.(opencdc.StructuredData)["int_column"].(int64))
	}

	return keys
}

// Invariant 3: a transaction with several statements delivers the rows of every
// statement, not only the last one (#171). Covers several ROW events in one
// transaction, a multi-row event, and a transaction split across Recv calls.
//
// guard: cdc-keeps-all-row-events tests=^TestCDC_AllRowEventsOfATransactionAreDelivered$
func TestCDC_AllRowEventsOfATransactionAreDelivered(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		batches [][]*binlogdata.VEvent
		want    []int64
	}{
		{
			name: "three statements in one transaction",
			batches: [][]*binlogdata.VEvent{{
				fieldEvent(), rowEventOf("1"), rowEventOf("2"), rowEventOf("3"), vgtidEvent("MySQL56/u:1-2"),
			}},
			want: []int64{1, 2, 3},
		},
		{
			name: "one statement with several rows plus another statement",
			batches: [][]*binlogdata.VEvent{{
				fieldEvent(), rowEventOf("1", "2", "3"), rowEventOf("4"), vgtidEvent("MySQL56/u:1-2"),
			}},
			want: []int64{1, 2, 3, 4},
		},
		{
			name: "transaction split across Recv calls",
			batches: [][]*binlogdata.VEvent{
				{fieldEvent(), rowEventOf("1"), rowEventOf("2")},
				{rowEventOf("3"), vgtidEvent("MySQL56/u:1-2")},
			},
			want: []int64{1, 2, 3},
		},
		{
			name: "two transactions do not leak into each other",
			batches: [][]*binlogdata.VEvent{{
				fieldEvent(), rowEventOf("1"), rowEventOf("2"), vgtidEvent("MySQL56/u:1-2"),
				rowEventOf("3"), vgtidEvent("MySQL56/u:1-3"),
			}},
			want: []int64{1, 2, 3},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			is := is.New(t)

			is.Equal(keysOf(drainCDC(t, tt.batches...)), tt.want)
		})
	}
}

// Invariant 2: the position of every record but the last of a transaction is
// the GTID from before it; only the last carries the GTID after the commit
// (#172).
//
// guard: cdc-partial-ack-resumes-before-transaction tests=^TestCDC_TransactionPositions$
func TestCDC_TransactionPositions(t *testing.T) {
	t.Parallel()
	is := is.New(t)

	recs := drainCDC(t, []*binlogdata.VEvent{
		fieldEvent(),
		rowEventOf("1", "2"), rowEventOf("3"), vgtidEvent("MySQL56/u:1-2"),
		rowEventOf("4"), vgtidEvent("MySQL56/u:1-3"),
	})
	is.Equal(len(recs), 4)

	want := []string{"MySQL56/u:1-1", "MySQL56/u:1-1", "MySQL56/u:1-2", "MySQL56/u:1-3"}
	for i, r := range recs {
		pos, err := ParsePosition(r.Position)
		is.NoErr(err)
		is.Equal(len(pos.ShardGtids), 1)
		is.Equal(pos.ShardGtids[0].Gtid, want[i])
	}
}

// Conduit treats a position as the identity of a record and refuses two records
// with the same one (pipeline.duplicate_source_position). Records on either side
// of a transaction boundary, or one row changed twice in a transaction, used to
// get byte-identical positions.
func TestCDC_EveryRecordHasADistinctPosition(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		batches [][]*binlogdata.VEvent
	}{
		{
			name: "the same row twice in one transaction",
			batches: [][]*binlogdata.VEvent{{
				fieldEvent(), rowEventOf("1"), rowEventOf("1"), rowEventOf("1"), vgtidEvent("MySQL56/u:1-2"),
			}},
		},
		{
			name: "the row that ends one transaction starts the next",
			batches: [][]*binlogdata.VEvent{{
				fieldEvent(),
				rowEventOf("1"), vgtidEvent("MySQL56/u:1-2"),
				rowEventOf("1"), rowEventOf("2"), vgtidEvent("MySQL56/u:1-3"),
			}},
		},
		{
			name: "both at once, across Recv calls",
			batches: [][]*binlogdata.VEvent{
				{fieldEvent(), rowEventOf("1"), vgtidEvent("MySQL56/u:1-2"), rowEventOf("1")},
				{rowEventOf("1"), rowEventOf("2"), vgtidEvent("MySQL56/u:1-3"), rowEventOf("2"), vgtidEvent("MySQL56/u:1-4")},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			is := is.New(t)

			recs := drainCDC(t, tt.batches...)
			is.True(len(recs) >= 3)

			seen := map[string]int{}
			for i, r := range recs {
				if j, dup := seen[string(r.Position)]; dup {
					t.Fatalf("records %d and %d have the same position %s", j, i, r.Position)
				}
				seen[string(r.Position)] = i

				// Resume ignores tx_gtid and tx_row: the position still parses
				// and its start GTIDs are the resume point.
				pos, err := ParsePosition(r.Position)
				is.NoErr(err)
				is.NoErr(pos.checkStartGTID())
			}
		})
	}
}

// A FIELD event in the middle of a transaction must not re-type the rows that
// arrived before it: each row is decoded with the fields that applied to it.
func TestCDC_FieldEventMidTransactionDoesNotRetypePendingRows(t *testing.T) {
	t.Parallel()
	is := is.New(t)

	retyped := &binlogdata.VEvent{Type: binlogdata.VEventType_FIELD, FieldEvent: &binlogdata.FieldEvent{
		// text_column becomes an integer: "v1" cannot be decoded with it.
		Fields: []*query.Field{{Name: "int_column", Type: query.Type_INT32}, {Name: "text_column", Type: query.Type_INT32}},
	}}
	later := &binlogdata.VEvent{Type: binlogdata.VEventType_ROW, RowEvent: &binlogdata.RowEvent{
		RowChanges: []*binlogdata.RowChange{{After: vitessRow(strp("2"), strp("7"))}},
	}}

	recs := drainCDC(t, []*binlogdata.VEvent{
		fieldEvent(), rowEventOf("1"), retyped, later, vgtidEvent("MySQL56/u:1-2"),
	})
	is.Equal(len(recs), 2)

	first := recs[0].Payload.After.(opencdc.StructuredData)
	is.Equal(first["text_column"], "v1")
	second := recs[1].Payload.After.(opencdc.StructuredData)
	is.Equal(second["text_column"], int64(7))
}

func TestPosition_CurrentGTIDIsRefused(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		gtid string
		code string
	}{
		{"current", "current", CodePositionCurrentGTID},
		{"CURRENT", "CURRENT", CodePositionCurrentGTID},
		{"a real GTID", "MySQL56/u:1-5", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			is := is.New(t)

			p := &Position{Version: 1, Mode: ModeCDC, Keyspace: "test", ShardGtids: []*binlogdata.ShardGtid{
				{Keyspace: "test", Shard: "-80", Gtid: "MySQL56/u:1-5"},
				{Keyspace: "test", Shard: "80-", Gtid: tt.gtid},
			}}

			err := p.checkStartGTID()
			is.Equal(CodeOf(err), tt.code)
			if tt.code != "" {
				var ce *CodedError
				is.True(errors.As(err, &ce))
				is.Equal(ce.Path, "position.shard_gtids")
				is.True(strings.Contains(err.Error(), "shard 80-"))
				is.True(strings.Contains(ce.Fix, "Reset the source's position"))
			}
		})
	}
}

// Change capture has no fallback to "current": without a start position with
// GTIDs it fails closed before it touches the network.
func TestNewCDC_RequiresAStartPosition(t *testing.T) {
	t.Parallel()

	for name, pos := range map[string]*Position{
		"nil":            nil,
		"no shard gtids": {Mode: ModeCDC, Keyspace: "test"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, err := newCDC(context.Background(), cdcParams{Position: pos})
			if CodeOf(err) != CodePositionMissingGTID {
				t.Fatalf("want %s, got %v", CodePositionMissingGTID, err)
			}
		})
	}
}
