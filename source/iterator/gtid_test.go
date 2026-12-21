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
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/query"
)

func testStartGtids() []*binlogdata.ShardGtid {
	return []*binlogdata.ShardGtid{
		{Keyspace: "test", Shard: "-80", Gtid: "MySQL56/aaaa:1-10"},
		{Keyspace: "test", Shard: "80-", Gtid: "MySQL56/bbbb:1-20"},
	}
}

// Invariant 3: CDC starts from the GTID captured before the snapshot, not from
// "current" (a nil position). A switch that passes no position loses the writes
// made while the snapshot ran.
//
// guard: switch-starts-cdc-at-start-gtid tests=^TestCombined_SwitchStartsCDCAtStartGTID$
func TestCombined_SwitchStartsCDCAtStartGTID(t *testing.T) {
	t.Parallel()
	is := is.New(t)

	var got *Position
	c := newTestCombined(func(_ context.Context, p cdcParams) (*cdc, error) {
		got = p.Position

		return newTestCDC(), nil
	})
	c.keyspace = "test"
	c.startGtids = testStartGtids()

	_, err := c.switchToCDCIterator(context.Background())
	is.NoErr(err)

	is.True(got != nil) // a nil position would resolve "current" at the switch
	is.Equal(got.Mode, Mode(ModeCDC))
	is.Equal(len(got.ShardGtids), 2)
	is.Equal(got.ShardGtids[0].Gtid, "MySQL56/aaaa:1-10")
	is.Equal(got.ShardGtids[1].Gtid, "MySQL56/bbbb:1-20")
}

type fakeResultStream struct{ results []*sqltypes.Result }

func (f *fakeResultStream) Recv() (*sqltypes.Result, error) {
	if len(f.results) == 0 {
		return nil, io.EOF
	}
	r := f.results[0]
	f.results = f.results[1:]

	return r, nil
}

// Invariant 2: every snapshot position carries the start GTID, so a restart at
// any snapshot record, including the last one, resumes CDC from it.
//
// guard: snapshot-position-carries-gtid tests=^TestSnapshot_PositionCarriesStartGTID$
func TestSnapshot_PositionCarriesStartGTID(t *testing.T) {
	t.Parallel()
	is := is.New(t)

	s := &snapshot{
		records:        make(chan opencdc.Record, 10),
		table:          "t",
		keyColumn:      "id",
		orderingColumn: "id",
		keyspace:       "test",
		startGtids:     testStartGtids(),
	}
	err := s.processStreamResults(context.Background(), &fakeResultStream{results: []*sqltypes.Result{{
		Fields: []*query.Field{{Name: "id", Type: query.Type_INT32}},
		Rows:   [][]sqltypes.Value{{sqltypes.MakeTrusted(query.Type_INT32, []byte("7"))}},
	}}})
	is.NoErr(err)

	rec := <-s.records
	pos, err := ParsePosition(rec.Position)
	is.NoErr(err)
	is.Equal(pos.Mode, Mode(ModeSnapshot))
	is.Equal(pos.Version, PositionVersion)
	is.Equal(len(pos.ShardGtids), 2)
	is.Equal(pos.ShardGtids[1].Gtid, "MySQL56/bbbb:1-20")
	is.NoErr(pos.checkStartGTID())
}

// The position upgrade matrix. v0.1.x CDC positions carry real GTIDs and
// resume unchanged; v0.1.x snapshot positions carry none and are refused.
func TestPosition_UpgradeFromV01(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		position string
		wantCode string
	}{
		{
			name:     "v0.1.x cdc position resumes unchanged",
			position: `{"mode":"cdc","keyspace":"test","last_processed_element_value":3,"shard_gtids":[{"keyspace":"test","shard":"-40","gtid":"MySQL56/aaaa:1-10"}]}`,
		},
		{
			name:     "v0.1.x snapshot position is refused",
			position: `{"mode":"snapshot","keyspace":"test","last_processed_element_value":3}`,
			wantCode: CodePositionMissingGTID,
		},
		{
			name:     "version 2 snapshot position resumes",
			position: `{"version":2,"mode":"snapshot","keyspace":"test","last_processed_element_value":3,"shard_gtids":[{"keyspace":"test","shard":"-40","gtid":"MySQL56/aaaa:1-10"}]}`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			is := is.New(t)

			pos, err := ParsePosition(opencdc.Position(tc.position))
			is.NoErr(err)
			is.Equal(CodeOf(pos.checkStartGTID()), tc.wantCode)
		})
	}
}

func TestPosition_MarshalWritesVersion(t *testing.T) {
	t.Parallel()
	is := is.New(t)

	b, err := (&Position{Mode: ModeCDC, Keyspace: "test"}).MarshalSDKPosition()
	is.NoErr(err)
	is.True(strings.Contains(string(b), `"version":2`))
}

type failingReader struct{ err error }

func (f failingReader) Recv() ([]*binlogdata.VEvent, error) { return nil, f.err }

// Invariant 3: a stream that cannot start from its GTID (purged binary logs)
// stops the source with a code and a fix; it does not continue from later.
func TestCDC_StreamErrorBeforeFirstEventIsCoded(t *testing.T) {
	t.Parallel()
	is := is.New(t)

	c := &cdc{
		reader:   failingReader{err: errors.New("Code: UNKNOWN")},
		errCh:    make(chan error, 1),
		stopCh:   make(chan struct{}, 1),
		position: &Position{Mode: ModeCDC, ShardGtids: testStartGtids()},
	}
	go c.listen(context.Background())

	err := <-c.errCh
	is.Equal(CodeOf(err), CodeGTIDUnavailable)
	is.True(strings.Contains(err.Error(), "-80=MySQL56/aaaa:1-10"))
	is.True(strings.Contains(err.Error(), "purged required binary logs"))
}

func TestNormalizeGTIDSet(t *testing.T) {
	t.Parallel()
	is := is.New(t)

	is.Equal(normalizeGTIDSet("aaaa:1-5,\nbbbb:1-3"), "aaaa:1-5,bbbb:1-3")
}
