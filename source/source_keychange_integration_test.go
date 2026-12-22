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
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-vitess/source/iterator"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
)

// Invariant 6 (#187): an update that changes a row's key must not leave the row
// under the old key at a destination that upserts by key. Vitess refuses an
// update of a primary vindex column ("VT12001: unsupported: you cannot UPDATE
// primary vindex columns", vttestserver v21.0.1), so the key can change in an
// unsharded keyspace, or in a sharded one where the key column is not the
// primary vindex. The second is refused at Open since v0.2.2 (the key column
// is unique per shard only); the first is covered with the statement from the
// issue.
//
// guard: key-change-emits-delete-of-old-key tests=^(TestCDC_KeyChangingUpdateDeletesTheOldKey|TestSource_CDC_KeyChangeRemovesTheOldRow)$
func TestSource_CDC_KeyChangeRemovesTheOldRow(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess (grpcvtgateconn.Dial)
	cases := []struct {
		name     string
		keyspace string
		vindex   string // the primary vindex column; empty in an unsharded keyspace
		// wantCode, if set, is the code Open refuses the table with. A key
		// column that is not the vindex is unique per shard only, so since
		// v0.2.2 the source refuses it (key_column_not_unique) instead of
		// keying records by a value two shards can share.
		wantCode string
	}{
		{name: "unsharded", keyspace: "unsharded"},
		{name: "sharded_key_is_not_the_vindex", keyspace: "test", vindex: "bigint_column", wantCode: iterator.CodeKeyColumnNotUnique},
	}

	for _, tc := range cases { //nolint:paralleltest // see above: vtgate dials must not run concurrently
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			ctx := context.Background()
			// A vschema entry outlives its table, so every run uses a new name.
			table := fmt.Sprintf("conduit_key_change_%s_%d", tc.name, time.Now().UnixNano()%1_000_000)

			cfg := prepareConfig(t, table)
			cfg[ConfigKeyspace] = tc.keyspace
			cfg[ConfigSnapshot] = "false"

			execSQL(ctx, t, cfg, fmt.Sprintf(queryCreateTestTable, table))
			if tc.vindex != "" {
				execSQL(ctx, t, cfg, fmt.Sprintf("alter vschema on %s add vindex hash(%s) using hash", table, tc.vindex))
			}
			waitTableReadable(ctx, t, cfg, table)
			t.Cleanup(func() {
				_ = clearData(ctx, cfg[ConfigAddress], cfg[ConfigKeyspace], cfg[ConfigTabletType], table)
			})

			s := new(Source)
			is.NoErr(configureSource(ctx, s, cfg))
			if tc.wantCode != "" {
				err := openFirstRun(ctx, s)
				is.Equal(iterator.CodeOf(err), tc.wantCode)

				return
			}
			is.NoErr(openFirstRun(ctx, s))
			t.Cleanup(func() { _ = s.Teardown(ctx) })

			// Every row has the same vindex value, so in the sharded case all of them
			// are on one shard and arrive in commit order (VStream does not order
			// events across shards), and row 5 marks the end.
			execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (int_column, bigint_column, text_column) values (1, 7, 'a')", table))
			execSQL(ctx, t, cfg, fmt.Sprintf("update %s set int_column = int_column + 1000 where int_column = 1", table))
			execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (int_column, bigint_column, text_column) values (5, 7, 'end')", table))

			readCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
			defer cancel()

			type change struct {
				op  opencdc.Operation
				key int64
			}
			var got []change
			// dest is a destination that upserts by key and deletes by key.
			dest := map[int64]string{}
			for {
				rec, err := readWithRetry(readCtx, t, s, 500*time.Millisecond)
				is.NoErr(err)

				var key struct {
					ID int64 `json:"int_column"`
				}
				is.NoErr(json.Unmarshal(rec.Key.Bytes(), &key))
				got = append(got, change{op: rec.Operation, key: key.ID})

				if rec.Operation == opencdc.OperationDelete {
					delete(dest, key.ID)
				} else {
					var after struct {
						Text string `json:"text_column"`
					}
					is.NoErr(json.Unmarshal(rec.Payload.After.Bytes(), &after))
					dest[key.ID] = after.Text
				}

				if key.ID == 5 {
					break
				}
			}

			t.Logf("records: %+v", got)
			is.Equal(got, []change{
				{op: opencdc.OperationCreate, key: 1},
				{op: opencdc.OperationDelete, key: 1},
				{op: opencdc.OperationCreate, key: 1001},
				{op: opencdc.OperationCreate, key: 5},
			})
			is.Equal(dest, map[int64]string{1001: "a", 5: "end"}) // no row under the old key 1
		})
	}
}
