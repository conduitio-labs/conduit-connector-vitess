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
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/proto/query"
)

// recordSource hands out records that were built by the connector's CDC
// iterator, so that they pass through the SDK's real source middleware chain.
type recordSource struct {
	sdk.UnimplementedSource

	cfg recordSourceConfig
	rec opencdc.Record
}

type recordSourceConfig struct {
	sdk.DefaultSourceMiddleware
}

func (s *recordSource) Config() sdk.SourceConfig                     { return &s.cfg }
func (s *recordSource) Open(context.Context, opencdc.Position) error { return nil }
func (s *recordSource) Teardown(context.Context) error               { return nil }
func (s *recordSource) Ack(context.Context, opencdc.Position) error  { return nil }
func (s *recordSource) Read(context.Context) (opencdc.Record, error) {
	return s.rec, nil
}

// Invariant 6: schema handling never silently mangles data.
//
// Vitess row images always carry every column, so "a field only one image has"
// shows up as a column that is NULL in one image and set in the other. The SDK
// used to infer the payload schema from After alone and encode Before with it:
// a value that only Before had was dropped without an error, and a value that
// only After had failed every read.
func TestCDC_UpdateWithNullInOneImage_SurvivesSDKSchemaChain(t *testing.T) {
	t.Parallel()

	fields := []*query.Field{
		{Name: "int_column", Type: query.Type_INT32},
		{Name: "text_column", Type: query.Type_TEXT},
	}
	intRow := sqltypes.MakeTrusted(query.Type_INT32, []byte("1"))
	text := sqltypes.MakeTrusted(query.Type_TEXT, []byte("Alex"))

	tests := []struct {
		name          string
		before, after []sqltypes.Value
		wantBefore    opencdc.StructuredData
		wantAfter     opencdc.StructuredData
	}{
		{
			name:       "value only in before (set to NULL)",
			before:     []sqltypes.Value{intRow, text},
			after:      []sqltypes.Value{intRow, sqltypes.NULL},
			wantBefore: opencdc.StructuredData{"int_column": int64(1), "text_column": "Alex"},
			wantAfter:  opencdc.StructuredData{"int_column": int64(1), "text_column": nil},
		},
		{
			name:       "value only in after (set from NULL)",
			before:     []sqltypes.Value{intRow, sqltypes.NULL},
			after:      []sqltypes.Value{intRow, text},
			wantBefore: opencdc.StructuredData{"int_column": int64(1), "text_column": nil},
			wantAfter:  opencdc.StructuredData{"int_column": int64(1), "text_column": "Alex"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			is := is.New(t)
			ctx := context.Background()

			c := &cdc{
				fields:         fields,
				table:          "users",
				keyColumn:      "int_column",
				orderingColumn: "int_column",
				position:       &Position{Mode: ModeCDC, Keyspace: "test"},
			}
			rec, err := c.transformRowsToRecord(tc.before, tc.after, opencdc.OperationUpdate)
			is.NoErr(err)

			src := sdk.SourceWithMiddleware(&recordSource{rec: rec})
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
