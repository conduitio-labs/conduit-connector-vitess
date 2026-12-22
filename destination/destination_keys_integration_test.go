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

package destination

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-vitess/source/iterator"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
)

// keysConfig creates a table in the unsharded keyspace and returns a
// destination configuration for it. The address is VITESS_ADDRESS, or the
// test/docker-compose.yml vtgate the other destination tests use.
func keysConfig(ctx context.Context, t *testing.T, ddl, keyColumn string) map[string]string {
	t.Helper()

	address := os.Getenv("VITESS_ADDRESS")
	if address == "" {
		address = "localhost:33575"
	}
	table := "conduit_dest_keys_" + strconv.FormatInt(time.Now().UnixNano(), 36)
	cfg := map[string]string{
		ConfigAddress:    address,
		ConfigTable:      table,
		ConfigKeyColumn:  keyColumn,
		ConfigKeyspace:   "unsharded",
		ConfigTabletType: "primary",
	}

	db, err := getTestConnection(ctx, address, cfg[ConfigKeyspace], cfg[ConfigTabletType])
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer db.Close()
	if ddl != "" {
		if _, err := db.ExecContext(ctx, fmt.Sprintf(ddl, table)); err != nil {
			t.Fatalf("create table: %v", err)
		}
		t.Cleanup(func() {
			_ = clearData(ctx, address, cfg[ConfigKeyspace], cfg[ConfigTabletType], table)
		})
	}

	return cfg
}

// Invariant 6: the destination deletes with WHERE <key column> = v. On a
// table whose primary key is (a, b), keyColumn a made v0.2.1 delete every row
// with that a when one of them was deleted at the source (#199). The
// destination refuses such a key column at Open, and a record that names
// such a table or key column at Write.
//
// guard: destination-key-column-not-unique-refused tests=^TestDestination_CompositeKeyFailsClosed$
func TestDestination_CompositeKeyFailsClosed(t *testing.T) { //nolint:paralleltest // vtgate dials race inside vitess
	ctx := context.Background()
	const ddl = "create table %s (a bigint not null, b bigint not null, u bigint not null, v varchar(8), " +
		"primary key (a, b), unique key (u))"

	t.Run("open", func(t *testing.T) { //nolint:paralleltest // vtgate dials race inside vitess
		is := is.New(t)
		cfg := keysConfig(ctx, t, ddl, "a")
		d := new(Destination)
		is.NoErr(configureDestination(ctx, d, cfg))
		err := d.Open(ctx)
		t.Logf("open: %v", err)
		is.Equal(iterator.CodeOf(err), CodeKeyColumnNotUnique)
		_ = d.Teardown(ctx)
	})

	t.Run("unique_key_column_accepted", func(t *testing.T) { //nolint:paralleltest // vtgate dials race inside vitess
		is := is.New(t)
		cfg := keysConfig(ctx, t, ddl, "u")
		d := new(Destination)
		is.NoErr(configureDestination(ctx, d, cfg))
		is.NoErr(d.Open(ctx))
		_ = d.Teardown(ctx)
	})

	// A record can name its own table (metadata vitess.table, as the Vitess
	// source sets it) and key column (its key): both are checked too.
	t.Run("record_names_composite_table", func(t *testing.T) { //nolint:paralleltest // vtgate dials race inside vitess
		is := is.New(t)
		target := keysConfig(ctx, t, ddl, "a")
		cfg := keysConfig(ctx, t, "create table %s (id bigint not null, primary key (id))", "id")
		d := new(Destination)
		is.NoErr(configureDestination(ctx, d, cfg))
		is.NoErr(d.Open(ctx))
		t.Cleanup(func() { _ = d.Teardown(ctx) })

		_, err := d.Write(ctx, []opencdc.Record{{
			Operation: opencdc.OperationDelete,
			Metadata:  opencdc.Metadata{"vitess.table": target[ConfigTable]},
			Key:       opencdc.StructuredData{"a": 1},
		}})
		t.Logf("write: %v", err)
		is.Equal(iterator.CodeOf(err), CodeKeyColumnNotUnique)
	})
}

// Invariant 6: a table whose keys cannot be read is not written.
//
// guard: destination-key-uniqueness-unknown-fails-closed tests=^TestDestination_KeyUniquenessUnknownFailsClosed$
func TestDestination_KeyUniquenessUnknownFailsClosed(t *testing.T) { //nolint:paralleltest // vtgate dials race inside vitess
	is := is.New(t)
	ctx := context.Background()
	cfg := keysConfig(ctx, t, "", "id") // no table
	d := new(Destination)
	is.NoErr(configureDestination(ctx, d, cfg))
	err := d.Open(ctx)
	t.Logf("open: %v", err)
	is.Equal(iterator.CodeOf(err), CodeKeyUniquenessUnknown)
	_ = d.Teardown(ctx)
}

// Invariant 6: a key column accepted at Open is not trusted forever. When the
// unique index is dropped while the destination runs, a write after the
// check TTL is refused instead of deleting by a column that now repeats.
//
// guard: destination-key-check-expires tests=^TestDestination_UniqueIndexDroppedAfterOpenFailsClosed$
func TestDestination_UniqueIndexDroppedAfterOpenFailsClosed(t *testing.T) { //nolint:paralleltest // vtgate dials race inside vitess
	is := is.New(t)
	ctx := context.Background()
	cfg := keysConfig(ctx, t, "create table %s (id bigint not null, u bigint not null, v varchar(8), "+
		"primary key (id), unique key uu (u))", "u")

	const ttl = time.Second
	d := &Destination{keyCheckTTL: ttl}
	is.NoErr(configureDestination(ctx, d, cfg))
	is.NoErr(d.Open(ctx))
	t.Cleanup(func() { _ = d.Teardown(ctx) })

	write := func(u int, op opencdc.Operation) error {
		rec := opencdc.Record{Operation: op, Key: opencdc.StructuredData{"u": u}}
		if op != opencdc.OperationDelete {
			rec.Payload.After = opencdc.StructuredData{"id": u, "u": u, "v": "x"}
		}
		_, err := d.Write(ctx, []opencdc.Record{rec})

		return err
	}
	is.NoErr(write(1, opencdc.OperationCreate))

	db, err := getTestConnection(ctx, cfg[ConfigAddress], cfg[ConfigKeyspace], cfg[ConfigTabletType])
	is.NoErr(err)
	defer db.Close()
	_, err = db.ExecContext(ctx, "alter table "+cfg[ConfigTable]+" drop index uu")
	is.NoErr(err)

	time.Sleep(ttl + 500*time.Millisecond)
	err = write(1, opencdc.OperationDelete)
	t.Logf("write after drop: %v", err)
	is.Equal(iterator.CodeOf(err), CodeKeyColumnNotUnique)
	err = write(2, opencdc.OperationCreate)
	is.Equal(iterator.CodeOf(err), CodeKeyColumnNotUnique)
}
