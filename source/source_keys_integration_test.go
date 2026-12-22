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

// Tests for #198 and #199: a table the source cannot key or page by one
// column that identifies one row is refused at Open, with a coded error,
// instead of losing or merging rows. On v0.2.1 every one of these tables
// opened and lost data silently. They run against the vttestserver of
// test/docker-compose.yml (VITESS_ADDRESS) and are skipped without it.

// keysTable creates a table in the unsharded keyspace and returns a source
// configuration for it.
func keysTable(ctx context.Context, t *testing.T, prefix, ddl string, cfgOverrides map[string]string) map[string]string {
	t.Helper()

	table := freshTable(prefix)
	cfg := prepareConfig(t, table)
	cfg[ConfigKeyspace] = "unsharded"
	cfg[ConfigOrderingColumn] = "a"
	delete(cfg, ConfigKeyColumn)
	for k, v := range cfgOverrides {
		cfg[k] = v
	}

	execSQL(ctx, t, cfg, fmt.Sprintf(ddl, table))
	waitTableReadable(ctx, t, cfg, table)
	t.Cleanup(func() { execSQL(ctx, t, cfg, "drop table if exists "+table) })

	return cfg
}

// openCode configures and opens a source and returns the code it was refused
// with ("" if it opened). An opened source is torn down at test end.
func openCode(ctx context.Context, t *testing.T, cfg map[string]string) (*Source, string) {
	t.Helper()

	s := new(Source)
	if err := configureSource(ctx, s, cfg); err != nil {
		t.Fatalf("configure: %v", err)
	}
	err := openFirstRun(ctx, s)
	if err == nil {
		t.Cleanup(func() { _ = s.Teardown(ctx) })

		return s, ""
	}
	t.Logf("open: %v", err)

	return s, iterator.CodeOf(err)
}

// Invariant 6: keyed by the first column of a composite primary key, rows
// (1,1) and (1,2) share key {"a":1}: a destination that deletes by key removes
// both when one is deleted (seen on v0.2.1 against the Vitess destination).
//
// guard: composite-primary-key-refused tests=^TestSource_CompositePrimaryKeyFailsClosed$
func TestSource_CompositePrimaryKeyFailsClosed(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess (grpcvtgateconn.Dial)
	ctx := context.Background()
	const ddl = "create table %s (a bigint not null, b bigint not null, u bigint not null, v varchar(8), " +
		"primary key (a, b), unique key (u))"

	for _, snapshot := range []string{"true", "false"} { //nolint:paralleltest // as above
		t.Run("snapshot="+snapshot, func(t *testing.T) {
			is := is.New(t)
			cfg := keysTable(ctx, t, "conduit_keys_composite", ddl, map[string]string{
				ConfigSnapshot: snapshot, ConfigOrderingColumn: "u",
			})

			// keyColumn auto-detected: the primary key has two columns.
			_, code := openCode(ctx, t, cfg)
			is.Equal(code, iterator.CodeCompositePrimaryKey)

			// keyColumn set to one column of the primary key.
			cfg[ConfigKeyColumn] = "a"
			_, code = openCode(ctx, t, cfg)
			is.Equal(code, iterator.CodeCompositePrimaryKey)

			// keyColumn set to a column that is UNIQUE NOT NULL on its own:
			// every record key names one row, so the table is accepted.
			cfg[ConfigKeyColumn] = "u"
			_, code = openCode(ctx, t, cfg)
			is.Equal(code, "")
		})
	}
}

// Invariant 6: a key column that repeats merges rows at a destination that
// upserts by key, and a delete by it removes every row sharing the value.
//
// guard: key-column-not-unique-refused tests=^TestSource_KeyColumnNotUniqueFailsClosed$
func TestSource_KeyColumnNotUniqueFailsClosed(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess (grpcvtgateconn.Dial)
	ctx := context.Background()
	const ddl = "create table %s (a bigint not null, k bigint not null, n bigint, v varchar(8), " +
		"primary key (a), key (k), unique key (n))"

	cases := []struct {
		name, keyColumn string
	}{
		{name: "indexed_not_unique", keyColumn: "k"},
		{name: "unique_but_nullable", keyColumn: "n"},
		{name: "no_index", keyColumn: "v"},
	}
	for _, tc := range cases { //nolint:paralleltest // as above
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			cfg := keysTable(ctx, t, "conduit_keys_keycol", ddl, map[string]string{
				ConfigSnapshot: "false", ConfigKeyColumn: tc.keyColumn,
			})
			_, code := openCode(ctx, t, cfg)
			is.Equal(code, iterator.CodeKeyColumnNotUnique)
		})
	}

	// In a sharded keyspace a MySQL unique index holds per shard only. The
	// key column must also be the column of the table's primary vindex.
	t.Run("sharded_unique_per_shard_only", func(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess
		is := is.New(t)
		table := freshTable("conduit_keys_sharded")
		cfg := prepareConfig(t, table)
		cfg[ConfigSnapshot] = "false"
		cfg[ConfigKeyColumn] = "u"
		execSQL(ctx, t, cfg, fmt.Sprintf("create table %s (int_column bigint not null, u bigint not null, "+
			"primary key (int_column), unique key (u))", table))
		execSQL(ctx, t, cfg, fmt.Sprintf(queryCreateTestVindex, table))
		waitTableReadable(ctx, t, cfg, table)

		_, code := openCode(ctx, t, cfg)
		is.Equal(code, iterator.CodeKeyColumnNotUnique)

		// The primary vindex column is unique across the keyspace.
		cfg[ConfigKeyColumn] = "int_column"
		_, code = openCode(ctx, t, cfg)
		is.Equal(code, "")
	})

	// A unique index plus a primary vindex on the column is not enough when
	// the vindex type is not one proven to place equal values on one shard
	// (here "null"); the check fails closed.
	t.Run("sharded_primary_vindex_type_not_proven", func(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess
		is := is.New(t)
		table := freshTable("conduit_keys_nullvdx")
		cfg := prepareConfig(t, table)
		cfg[ConfigSnapshot] = "false"
		execSQL(ctx, t, cfg, fmt.Sprintf("create table %s (int_column bigint not null, primary key (int_column))", table))
		execSQL(ctx, t, cfg, fmt.Sprintf("alter vschema on %s add vindex %s_nv(int_column) using `null`", table, table))
		waitTableReadable(ctx, t, cfg, table)

		_, code := openCode(ctx, t, cfg)
		is.Equal(code, iterator.CodeKeyColumnNotUnique)
	})
}

// Invariant 3: the snapshot pages by orderingColumn, so a column that repeats
// can skip rows (#198). Only refused when a snapshot will run.
//
// guard: ordering-column-not-unique-refused tests=^(TestSource_OrderingColumnNotUniqueFailsClosed|TestSource_Snapshot_NonUniqueOrderingColumnPaging)$
func TestSource_OrderingColumnNotUniqueFailsClosed(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess (grpcvtgateconn.Dial)
	is := is.New(t)
	ctx := context.Background()
	cfg := keysTable(ctx, t, "conduit_keys_ordering",
		"create table %s (id bigint not null, a bigint not null, v varchar(8), primary key (id), key (a))",
		map[string]string{ConfigKeyColumn: "id", ConfigOrderingColumn: "a"})

	_, code := openCode(ctx, t, cfg)
	is.Equal(code, iterator.CodeOrderingColumnNotUnique)

	// Change capture alone does not page, so the same table opens.
	cfg[ConfigSnapshot] = "false"
	_, code = openCode(ctx, t, cfg)
	is.Equal(code, "")
}

// Invariant 3: with batchSize 1 and rows (1,1), (1,2), (2,1) of a composite
// primary key (a, b), v0.2.1 paged by a and read (1,1) and (2,1): (1,2) was
// never delivered and nothing was logged. The source must either deliver
// every row or refuse to start.
func TestSource_Snapshot_NonUniqueOrderingColumnPaging(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess (grpcvtgateconn.Dial)
	is := is.New(t)
	ctx := context.Background()
	cfg := keysTable(ctx, t, "conduit_keys_paging",
		"create table %s (a bigint not null, b bigint not null, u bigint not null, v varchar(8), "+
			"primary key (a, b), unique key (u))",
		map[string]string{ConfigBatchSize: "1", ConfigKeyColumn: "u", ConfigOrderingColumn: "a"})
	execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (a, b, u, v) values (1, 1, 11, 'x'), (1, 2, 12, 'y'), (2, 1, 21, 'w')",
		cfg[ConfigTable]))

	s, code := openCode(ctx, t, cfg)
	if code != "" {
		is.Equal(code, iterator.CodeOrderingColumnNotUnique)

		return
	}

	readCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	got := map[int64]bool{}
	for len(got) < 3 {
		rec, err := readWithRetry(readCtx, t, s, 500*time.Millisecond)
		if err != nil {
			break
		}
		is.Equal(rec.Operation, opencdc.OperationSnapshot)
		var row struct {
			U int64 `json:"u"`
		}
		is.NoErr(json.Unmarshal(rec.Payload.After.Bytes(), &row))
		got[row.U] = true
	}
	is.Equal(got, map[int64]bool{11: true, 12: true, 21: true}) // every row of the snapshot is delivered
}

// Invariant 6: a table whose keys cannot be read is refused, never assumed to
// have a unique key.
//
// guard: key-uniqueness-unknown-fails-closed tests=^TestSource_KeyUniquenessUnknownFailsClosed$
func TestSource_KeyUniquenessUnknownFailsClosed(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess (grpcvtgateconn.Dial)
	is := is.New(t)
	ctx := context.Background()
	cfg := prepareConfig(t, freshTable("conduit_keys_missing"))
	cfg[ConfigKeyspace] = "unsharded"
	cfg[ConfigSnapshot] = "false"

	_, code := openCode(ctx, t, cfg)
	is.Equal(code, iterator.CodeKeyUniquenessUnknown)
}

// readUntilError reads from s until it returns an error other than a backoff,
// or ctx ends, and returns the values of column col of the records it read.
func readUntilError(ctx context.Context, t *testing.T, s *Source, col string) ([]int64, error) {
	t.Helper()

	var got []int64
	for {
		rec, err := readWithRetry(ctx, t, s, 200*time.Millisecond)
		if err != nil {
			return got, err
		}
		row := map[string]any{}
		is.New(t).NoErr(json.Unmarshal(rec.Payload.After.Bytes(), &row))
		v, _ := row[col].(float64)
		got = append(got, int64(v))
	}
}

// Invariant 6: the key column was unique at Open, and a DDL drops its index
// while change capture runs. The source must stop with the coded error at the
// first row after the DDL and emit nothing from that point on, so no
// position past the DDL can be acked.
//
// guard: cdc-rechecks-keys-after-ddl tests=^TestSource_CDC_UniqueIndexDroppedMidRunFailsClosed$
func TestSource_CDC_UniqueIndexDroppedMidRunFailsClosed(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess (grpcvtgateconn.Dial)
	is := is.New(t)
	ctx := context.Background()
	cfg := keysTable(ctx, t, "conduit_keys_cdc_ddl",
		"create table %s (a bigint not null, u bigint not null, v varchar(8), primary key (a), unique key uu (u))",
		map[string]string{ConfigSnapshot: "false", ConfigKeyColumn: "u"})
	table := cfg[ConfigTable]

	s, code := openCode(ctx, t, cfg)
	is.Equal(code, "")

	execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (a, u, v) values (1, 1, 'before')", table))
	readCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	rec, err := readWithRetry(readCtx, t, s, 200*time.Millisecond)
	is.NoErr(err) // the stream runs and delivers the row from before the DDL
	is.Equal(rec.Operation, opencdc.OperationCreate)

	execSQL(ctx, t, cfg, fmt.Sprintf("alter table %s drop index uu", table))
	execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (a, u, v) values (2, 1, 'after')", table))
	execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (a, u, v) values (3, 3, 'after')", table))

	readCtx2, cancel2 := context.WithTimeout(ctx, 20*time.Second)
	defer cancel2()
	got, err := readUntilError(readCtx2, t, s, "a")
	t.Logf("after the DDL: records %v, error %v", got, err)
	is.Equal(len(got), 0) // no record after the DDL
	is.Equal(iterator.CodeOf(err), iterator.CodeKeyColumnNotUnique)
}

// Invariant 3: the ordering column was unique at Open, and its index is
// dropped between two snapshot pages. The snapshot must stop with the coded
// error before it reads the next page by a column that can now repeat.
//
// guard: snapshot-rechecks-keys-per-page tests=^TestSource_Snapshot_OrderingIndexDroppedMidRunFailsClosed$
func TestSource_Snapshot_OrderingIndexDroppedMidRunFailsClosed(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess (grpcvtgateconn.Dial)
	is := is.New(t)
	ctx := context.Background()
	cfg := keysTable(ctx, t, "conduit_keys_snap_ddl",
		"create table %s (id bigint not null, a bigint not null, v varchar(8), primary key (id), unique key ua (a))",
		map[string]string{ConfigBatchSize: "1", ConfigKeyColumn: "id", ConfigOrderingColumn: "a"})
	table := cfg[ConfigTable]
	execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (id, a, v) values (1, 1, 'x'), (2, 2, 'y')", table))

	s, code := openCode(ctx, t, cfg)
	is.Equal(code, "")
	readCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	rec, err := readWithRetry(readCtx, t, s, 200*time.Millisecond)
	is.NoErr(err) // first page, read while the index exists
	is.Equal(rec.Operation, opencdc.OperationSnapshot)

	execSQL(ctx, t, cfg, fmt.Sprintf("alter table %s drop index ua", table))
	execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (id, a, v) values (3, 1, 'dup')", table))

	got, err := readUntilError(readCtx, t, s, "id")
	t.Logf("after the DDL: records %v, error %v", got, err)
	is.Equal(len(got), 0) // no page read after the DDL
	is.Equal(iterator.CodeOf(err), iterator.CodeOrderingColumnNotUnique)
}
