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

// Package keycheck reads, from the database itself, whether one column
// identifies at most one row of a table across the whole keyspace.
//
// The source keys records and pages its snapshot by a single column, and the
// destination deletes and upserts by a single column. When that column does not
// identify one row, rows are silently lost or merged: a composite primary key
// (a, b) keyed by a alone gives rows (1, 1) and (1, 2) the same record key, a
// delete of one removes both at the destination, a change of b looks like an
// update of the same row, and keyset paging by a non-unique column skips rows
// that share a value across a page boundary. The connector supports only
// single-column keys until multi-column keys land (#43), so both sides check
// at Open and refuse a column that is not provably unique.
//
// A column is unique when:
//
//   - MySQL has a UNIQUE (or PRIMARY) index on that column alone, and the
//     column is NOT NULL (NULLs repeat under a unique index and are skipped by
//     keyset paging); and
//   - the keyspace has a single shard, or the table's primary vindex is on that
//     column alone and of a type that computes the shard from the value alone
//     (shardingVindexTypes). A MySQL unique index holds per shard only; such a
//     vindex puts equal values on the same shard, where the index sees them.
//     Both conditions are required; the vindex alone proves nothing.
//
// Everything is read from information_schema and the vschema through vtgate,
// never taken from configuration. When any of it cannot be read, Load returns
// an error and callers fail closed.
package keycheck

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Query runs a statement in the keyspace and returns every row as strings
// (NULL as ""). The source passes a vtgate session, the destination a
// database/sql handle.
type Query func(ctx context.Context, stmt string) ([][]string, error)

// shardingVindexTypes are the vindex types that, as a table's primary vindex,
// send equal values of its column to the same shard. Each was checked in the
// Vitess v0.21.1 source (go/vt/vtgate/vindexes), the version vttestserver
// v21.0.1 runs: IsUnique is true, NeedsVCursor is false, and Map computes the
// keyspace ID from the value alone, with no lookup table, parameters or state.
//
// Left out, so they fail closed: lookup vindexes (they use a vcursor and
// cannot be primary), "null" (maps every value to one fixed keyspace ID; safe
// in principle, but not needed and not tested here), "numeric_static_map"
// (its mapping comes from a parameter file), "region_*" and "cfc" (several
// columns or prefix semantics), "multicol", and any type added after v21.
//
// Invariant 6: only proven types make a per-shard unique index global.
// guard: sharding-vindex-types-proven tests=^TestSource_KeyColumnNotUniqueFailsClosed$
var shardingVindexTypes = []string{
	"binary", "binary_md5", "hash", "numeric", "reverse_bits", //nolint:goconst // vindex type names, each written once here; tests repeat them
	"unicode_loose_md5", "unicode_loose_xxhash", "xxhash",
}

// Table is what the database says about a table's keys. Column names are
// compared case-insensitively, as MySQL does.
type Table struct {
	Keyspace string
	Name     string
	// PrimaryKey is the primary key's columns in index order, as the
	// database spells them; empty if the table has none.
	PrimaryKey []string
	// uniqueAlone holds (lower-case) columns with a UNIQUE or PRIMARY index on
	// them alone.
	uniqueAlone map[string]bool
	// notNull holds NOT NULL columns.
	notNull map[string]bool
	// shards is the number of shards of the keyspace.
	shards int
	// shardedBy is the (lower-case) column of the table's primary vindex,
	// when that vindex is on one column and of a type in shardingVindexTypes;
	// "" otherwise.
	shardedBy string
}

// Load reads the keys of table in keyspace. It fails if the table does not
// exist or any lookup fails, so that callers fail closed.
func Load(ctx context.Context, query Query, keyspace, table string) (Table, error) {
	q := withRetries(query)
	t := Table{
		Keyspace:    keyspace,
		Name:        table,
		uniqueAlone: map[string]bool{},
		notNull:     map[string]bool{},
	}
	name := quoteString(table)

	cols, err := q(ctx, "select column_name, is_nullable from information_schema.columns "+
		"where table_schema = database() and table_name = "+name)
	if err != nil {
		return t, fmt.Errorf("read the columns of %s: %w", table, err)
	}
	if len(cols) == 0 {
		return t, fmt.Errorf("table %s not found in keyspace %s", table, keyspace)
	}
	for _, c := range cols {
		if len(c) < 2 {
			return t, fmt.Errorf("read the columns of %s: unexpected row %q", table, c)
		}
		if strings.EqualFold(c[1], "NO") {
			t.notNull[strings.ToLower(c[0])] = true
		}
	}

	idx, err := q(ctx, "select index_name, non_unique, seq_in_index, column_name from information_schema.statistics "+
		"where table_schema = database() and table_name = "+name+" order by index_name, seq_in_index")
	if err != nil {
		return t, fmt.Errorf("read the indexes of %s: %w", table, err)
	}
	if err := t.readIndexes(idx); err != nil {
		return t, err
	}

	shards, err := q(ctx, "show vitess_shards")
	if err != nil {
		return t, fmt.Errorf("read the shards of keyspace %s: %w", keyspace, err)
	}
	for _, s := range shards {
		if len(s) > 0 && strings.HasPrefix(s[0], keyspace+"/") {
			t.shards++
		}
	}
	if t.shards == 0 {
		return t, fmt.Errorf("keyspace %s has no shards in show vitess_shards", keyspace)
	}

	if t.shards > 1 {
		vindexes, err := q(ctx, "show vschema vindexes on "+quoteIdent(table))
		if err != nil {
			return t, fmt.Errorf("read the vindexes of %s: %w", table, err)
		}
		// Rows are Columns, Name, Type, Params, Owner, in the order of the
		// table's column vindexes; the first is the primary vindex, which
		// decides the shard of a row (v0.21.1 planbuilder/show.go and
		// vindexes/vschema.go). Only it counts: a secondary vindex does not
		// place rows.
		if len(vindexes) > 0 {
			v := vindexes[0]
			if len(v) < 3 {
				return t, fmt.Errorf("read the vindexes of %s: unexpected row %q", table, v)
			}
			col := strings.ToLower(strings.TrimSpace(v[0]))
			if col != "" && !strings.Contains(col, ",") && slices.Contains(shardingVindexTypes, strings.ToLower(v[2])) {
				t.shardedBy = col
			}
		}
	}

	return t, nil
}

// attempts and retryDelay bound the retries of a failed lookup. vtgate can
// fail a metadata statement for a reason that is gone a moment later (seen on
// v21: SHOW VITESS_SHARDS returned "keyspace names fetch error: context
// canceled" while another client disconnected). After the last attempt the
// error stands and the caller fails closed.
const attempts = 5

var retryDelay = 500 * time.Millisecond // a variable so unit tests run fast

func withRetries(q Query) Query {
	return func(ctx context.Context, stmt string) ([][]string, error) {
		var err error
		for i := 0; i < attempts; i++ {
			var rows [][]string
			if rows, err = q(ctx, stmt); err == nil {
				return rows, nil
			}
			select {
			case <-ctx.Done():
				return nil, errors.Join(err, ctx.Err())
			case <-time.After(retryDelay):
			}
		}

		return nil, err
	}
}

func (t *Table) readIndexes(rows [][]string) error {
	type index struct {
		unique bool
		cols   []string
	}
	indexes := map[string]*index{}
	for _, r := range rows {
		if len(r) < 4 {
			return fmt.Errorf("read the indexes of %s: unexpected row %q", t.Name, r)
		}
		nonUnique, err := strconv.Atoi(r[1])
		if err != nil {
			return fmt.Errorf("read the indexes of %s: non_unique %q: %w", t.Name, r[1], err)
		}
		ix := indexes[r[0]]
		if ix == nil {
			ix = &index{unique: nonUnique == 0}
			indexes[r[0]] = ix
		}
		ix.cols = append(ix.cols, r[3])
	}
	for name, ix := range indexes {
		if strings.EqualFold(name, "PRIMARY") {
			t.PrimaryKey = ix.cols
		}
		if ix.unique && len(ix.cols) == 1 {
			t.uniqueAlone[strings.ToLower(ix.cols[0])] = true
		}
	}

	return nil
}

// Unique reports whether column identifies at most one row of the table
// across the keyspace. If not, the reason says why, for an error message.
func (t Table) Unique(column string) (bool, string) {
	col := strings.ToLower(column)
	switch {
	case !t.uniqueAlone[col]:
		return false, fmt.Sprintf("column %q of table %s has no UNIQUE or PRIMARY KEY index on it alone", column, t.Name)
	case !t.notNull[col]:
		return false, fmt.Sprintf("column %q of table %s is nullable (NULLs repeat under a unique index)", column, t.Name)
	// A vindex is never proof of uniqueness on its own: this case is reached
	// only when the column already has a unique index on every shard, and it
	// adds that equal values cannot sit on two shards.
	case t.shards > 1 && t.shardedBy != col:
		return false, fmt.Sprintf("column %q of table %s is unique per shard only: keyspace %s has %d shards and "+
			"the table's primary vindex is not a deterministic one on that column alone (%s)",
			column, t.Name, t.Keyspace, t.shards, strings.Join(shardingVindexTypes, ", "))
	default:
		return true, ""
	}
}

// Fix is the remedy every refusal names until multi-column keys land.
const Fix = "use a table or ordering column with a single-column unique key (UNIQUE or PRIMARY KEY on that column " +
	"alone, NOT NULL, and in a sharded keyspace the primary vindex on it, of type hash, xxhash, binary, binary_md5, numeric, reverse_bits, unicode_loose_md5 or unicode_loose_xxhash); multi-column keys are tracked in " +
	"https://github.com/conduitio-labs/conduit-connector-vitess/issues/43"

// quoteString returns s as a MySQL string literal.
func quoteString(s string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(s) + "'"
}

// quoteIdent returns s as a MySQL identifier.
func quoteIdent(s string) string {
	return "`" + strings.ReplaceAll(s, "`", "``") + "`"
}
