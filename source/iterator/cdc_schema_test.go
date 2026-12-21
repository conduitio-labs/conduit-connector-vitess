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
	"os"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/conduitio/conduit-connector-sdk/schema"
	"github.com/matryer/is"
	"vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/query"
)

// recordSource hands out the records the connector's CDC iterator built, so
// that they pass through the SDK's real source middleware chain. It returns
// the records once, then blocks until its context is done, like a source with
// nothing more to read. Returning the same record again would make the SDK's
// background read goroutine mutate its metadata while the test reads it.
type recordSource struct {
	sdk.UnimplementedSource

	cfg  recordSourceConfig
	recs chan opencdc.Record
}

type recordSourceConfig struct {
	sdk.DefaultSourceMiddleware
}

func (s *recordSource) Config() sdk.SourceConfig                     { return &s.cfg }
func (s *recordSource) Open(context.Context, opencdc.Position) error { return nil }
func (s *recordSource) Teardown(context.Context) error               { return nil }
func (s *recordSource) Ack(context.Context, opencdc.Position) error  { return nil }
func (s *recordSource) Read(ctx context.Context) (opencdc.Record, error) {
	select {
	case rec := <-s.recs:
		return rec, nil
	case <-ctx.Done():
		return opencdc.Record{}, ctx.Err()
	}
}

// vitessRow builds a binlog row; a nil value is a NULL (length -1).
func vitessRow(values ...*string) *query.Row {
	row := &query.Row{}
	for _, v := range values {
		if v == nil {
			row.Lengths = append(row.Lengths, -1)

			continue
		}
		row.Lengths = append(row.Lengths, int64(len(*v)))
		row.Values = append(row.Values, *v...)
	}

	return row
}

func strp(s string) *string { return &s }

// Invariant 6: schema handling never silently mangles data.
//
// Vitess row images carry every column, so "a field only one image has" shows
// up as a column that is NULL in one image and set in the other. Before SDK
// v0.18.3 the payload schema was inferred from After alone and Before was
// encoded with it. A value that is NULL in Before and set in After failed
// every read, and the pipeline stopped on each restart. The other direction
// already worked on v0.18.2 (the test pins it); the silent drop of a field only
// Before has cannot occur through this connector, because it always emits
// every column.
//
// The record is built from a VEvent by processTransaction, as the vstream
// listener does, then read through the SDK's default middleware chain.
func TestCDC_UpdateWithNullInOneImage_SurvivesSDKSchemaChain(t *testing.T) {
	t.Parallel()

	fields := []*query.Field{
		{Name: "int_column", Type: query.Type_INT32},
		{Name: "text_column", Type: query.Type_TEXT},
	}

	tests := []struct {
		name          string
		before, after *query.Row
		wantBefore    opencdc.StructuredData
		wantAfter     opencdc.StructuredData
	}{
		{
			name:       "value only in before (set to NULL)",
			before:     vitessRow(strp("1"), strp("Alex")),
			after:      vitessRow(strp("1"), nil),
			wantBefore: opencdc.StructuredData{"int_column": int64(1), "text_column": "Alex"},
			wantAfter:  opencdc.StructuredData{"int_column": int64(1), "text_column": nil},
		},
		{
			name:       "value only in after (set from NULL)",
			before:     vitessRow(strp("1"), nil),
			after:      vitessRow(strp("1"), strp("Alex")),
			wantBefore: opencdc.StructuredData{"int_column": int64(1), "text_column": nil},
			wantAfter:  opencdc.StructuredData{"int_column": int64(1), "text_column": "Alex"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			is := is.New(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			c := &cdc{
				fields:         fields,
				table:          "users",
				keyColumn:      "int_column",
				orderingColumn: "int_column",
				position:       &Position{Mode: ModeCDC, Keyspace: "test"},
				records:        make(chan opencdc.Record, 1),
			}
			is.NoErr(c.processTransaction([]pendingRow{{
				fields: fields,
				event: &binlogdata.VEvent{
					Type: binlogdata.VEventType_ROW,
					RowEvent: &binlogdata.RowEvent{
						RowChanges: []*binlogdata.RowChange{{Before: tc.before, After: tc.after}},
					},
				},
			}}, nil))
			rec := <-c.records
			is.Equal(rec.Operation, opencdc.OperationUpdate)

			recs := make(chan opencdc.Record, 1)
			recs <- rec
			src := sdk.SourceWithMiddleware(&recordSource{recs: recs})
			defer func() { is.NoErr(src.Teardown(ctx)) }()

			raw, err := os.ReadFile("../../connector.yaml")
			is.NoErr(err)
			spec, err := sdk.ParseYAMLSpecification(ctx, string(raw), "")
			is.NoErr(err)
			is.NoErr(sdk.Util.ParseConfig(ctx, map[string]string{
				// The connector's required parameters; the SDK's schema
				// extraction and encoding stay at their defaults (on).
				"address": "localhost:15991", "table": "users", "keyspace": "test", "orderingColumn": "int_column",
			}, src.Config(), spec.SourceParams))
			is.NoErr(src.Open(ctx, nil))

			got, err := src.Read(ctx)
			is.NoErr(err) // the read must not fail on a differing shape

			subject, err := got.Metadata.GetPayloadSchemaSubject()
			is.NoErr(err)
			version, err := got.Metadata.GetPayloadSchemaVersion()
			is.NoErr(err)
			sch, err := schema.Get(ctx, subject, version)
			is.NoErr(err)

			var before, after opencdc.StructuredData
			is.NoErr(sch.Unmarshal(got.Payload.Before.Bytes(), &before))
			is.NoErr(sch.Unmarshal(got.Payload.After.Bytes(), &after))
			is.Equal(before, tc.wantBefore)
			is.Equal(after, tc.wantAfter)
		})
	}
}
