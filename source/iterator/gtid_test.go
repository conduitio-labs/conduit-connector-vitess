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
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
	"github.com/rs/zerolog"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/proto/topodata"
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

// Invariant 3: a stream that failed makes Read fail, it does not make it back
// off for ever. The SDK calls HasNext first and Next only when HasNext says
// true, so the error must come out of HasNext. This drives the iterator the way
// Source.Read does.
//
// guard: cdc-hasnext-reports-stream-error tests=^TestCombined_HasNextReportsStreamError$
func TestCombined_HasNextReportsStreamError(t *testing.T) {
	t.Parallel()
	is := is.New(t)
	ctx := context.Background()

	c := &cdc{
		reader:   failingReader{err: errors.New("Code: UNKNOWN")},
		errCh:    make(chan error, 1),
		stopCh:   make(chan struct{}, 1),
		records:  make(chan opencdc.Record, 1),
		position: &Position{Mode: ModeCDC, ShardGtids: testStartGtids()},
	}
	combined := &Combined{cdc: c}
	go c.listen(ctx)

	var err error
	for range 500 { // wait for the stream to fail, like Read's backoff loop
		var hasNext bool
		hasNext, err = combined.HasNext(ctx)
		if err != nil {
			break
		}
		is.True(!hasNext)
		time.Sleep(10 * time.Millisecond)
	}

	is.Equal(CodeOf(err), CodeGTIDUnavailable)

	// The stream does not come back: every later call fails too.
	_, err = combined.HasNext(ctx)
	is.Equal(CodeOf(err), CodeGTIDUnavailable)
}

// Records that arrived before the failure are delivered before the error.
func TestCDC_HasNextDeliversRecordsBeforeTheError(t *testing.T) {
	t.Parallel()
	is := is.New(t)
	ctx := context.Background()

	c := &cdc{errCh: make(chan error, 1), records: make(chan opencdc.Record, 1)}
	c.records <- opencdc.Record{}
	c.errCh <- errors.New("boom")

	hasNext, err := c.HasNext(ctx)
	is.NoErr(err)
	is.True(hasNext)
	_, err = c.Next(ctx)
	is.NoErr(err)

	_, err = c.HasNext(ctx)
	is.True(err != nil)
}

func TestPosition_MissingGTIDMessageNamesTheRealOrigin(t *testing.T) {
	t.Parallel()
	is := is.New(t)

	v1 := (&Position{Mode: ModeSnapshot}).checkStartGTID()
	is.True(strings.Contains(v1.Error(), "connector v0.1.x"))

	v2 := (&Position{Version: PositionVersion, Mode: ModeSnapshot}).checkStartGTID()
	is.True(!strings.Contains(v2.Error(), "v0.1.x"))
	is.True(strings.Contains(v2.Error(), "no shard_gtids"))
}

func TestCodedError_NamesTheConfigPath(t *testing.T) {
	t.Parallel()
	is := is.New(t)

	err := gtidCaptureError("ks", "tabletType", errors.New("x"))
	is.True(strings.Contains(err.Error(), `(config "tabletType")`))
	is.Equal(CodeOf(err), CodeGTIDCaptureFailed)
}

// Invariant 3: a snapshot on a tablet type that can lag is refused before
// anything is dialed (the address below is unreachable on purpose).
//
// guard: snapshot-non-primary-refused tests=^TestNewCombined_SnapshotTabletType$
func TestNewCombined_SnapshotTabletType(t *testing.T) {
	t.Parallel()

	cdcPos := &Position{Version: PositionVersion, Mode: ModeCDC, ShardGtids: testStartGtids()}

	tests := []struct {
		name    string
		params  CombinedParams
		refused bool
	}{
		{"empty tablet type, snapshot on", CombinedParams{Snapshot: true}, true},
		{"replica, snapshot on", CombinedParams{Snapshot: true, TabletType: "replica"}, true},
		{"rdonly, snapshot on", CombinedParams{Snapshot: true, TabletType: "rdonly"}, true},
		{"replica, snapshot off", CombinedParams{TabletType: "replica"}, false},
		{"empty, snapshot off", CombinedParams{}, false},
		{"replica, resuming CDC", CombinedParams{Snapshot: true, TabletType: "replica", Position: cdcPos}, false},
		{"replica, opt-in", CombinedParams{Snapshot: true, TabletType: "replica", AllowReplicaLossWindow: true}, false},
		{"primary, snapshot on", CombinedParams{Snapshot: true, TabletType: "primary"}, false},
		{"master is the primary's alias", CombinedParams{Snapshot: true, TabletType: "master"}, false},
		{"MASTER, snapshot on", CombinedParams{Snapshot: true, TabletType: "MASTER"}, false},
		{"upper case REPLICA, snapshot on", CombinedParams{Snapshot: true, TabletType: "REPLICA"}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			is := is.New(t)

			err := checkSnapshotTabletType(context.Background(), tt.params)
			if !tt.refused {
				is.NoErr(err)

				return
			}

			is.Equal(CodeOf(err), CodeSnapshotOnNonPrimary)
			var ce *CodedError
			is.True(errors.As(err, &ce))
			is.Equal(ce.Path, "tabletType")
			is.True(strings.Contains(ce.Fix, "tabletType: primary"))
			is.True(strings.Contains(ce.Fix, "snapshot.allowReplicaLossWindow"))

			// NewCombined itself refuses, before it dials.
			tt.params.Address = "127.0.0.1:1"
			// Positive, so that a NewCombined that skips the check fails by
			// assertion, not by a panic in the retrying dialer.
			tt.params.RetryTimeout = time.Millisecond
			tt.params.MaxRetries = 0
			dialCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, err = NewCombined(dialCtx, tt.params)
			is.Equal(CodeOf(err), CodeSnapshotOnNonPrimary)
		})
	}
}

func TestCheckSnapshotTabletType_OptInWarns(t *testing.T) {
	t.Parallel()
	is := is.New(t)

	var buf bytes.Buffer
	logger := zerolog.New(&buf)
	ctx := logger.WithContext(context.Background())

	is.NoErr(checkSnapshotTabletType(ctx, CombinedParams{
		Snapshot: true, TabletType: "replica", AllowReplicaLossWindow: true,
	}))
	is.True(strings.Contains(buf.String(), "warn"))
	is.True(strings.Contains(buf.String(), "allowReplicaLossWindow"))
}

// The tablet type VStream is opened with comes from the Vitess enum:
// case-insensitive, with aliases. A lower-case name used to become UNKNOWN,
// which vtgate routes to the primary.
func TestVstreamTabletType(t *testing.T) {
	t.Parallel()

	tests := []struct {
		in   string
		want topodata.TabletType
	}{
		{"replica", topodata.TabletType_REPLICA},
		{"REPLICA", topodata.TabletType_REPLICA},
		{"rdonly", topodata.TabletType_RDONLY},
		{"RDONLY", topodata.TabletType_RDONLY},
		{"primary", topodata.TabletType_PRIMARY},
		{"master", topodata.TabletType_PRIMARY},
		{"", topodata.TabletType_PRIMARY},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			t.Parallel()
			is := is.New(t)

			got, err := vstreamTabletType(tt.in)
			is.NoErr(err)
			is.Equal(got, tt.want)
		})
	}

	_, err := vstreamTabletType("bogus")
	is.New(t).Equal(CodeOf(err), CodeInvalidTabletType)
}
