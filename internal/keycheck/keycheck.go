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
//   - on every shard of the keyspace, read at its primary, MySQL has a UNIQUE
//     (or PRIMARY) index on that column alone and the column is NOT NULL
//     (NULLs repeat under a unique index and are skipped by keyset paging);
//     and
//   - the keyspace has a single shard, or the table's primary vindex is on that
//     column alone and agrees with MySQL on which values are equal: a numeric
//     vindex on an integer column, or a byte vindex on a column MySQL compares
//     byte by byte (VARBINARY, or VARCHAR with utf8mb4_0900_bin). A MySQL
//     unique index holds per shard only; such a vindex puts values MySQL calls
//     equal on the same shard, where the index sees them. Both conditions are
//     required; the vindex alone proves nothing.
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

// Query runs a statement against target (a vtgate target such as
// "ks@primary" or "ks:-80@primary") and returns every row as strings (NULL as
// ""). The source passes a vtgate session per target, the destination a
// database/sql handle per target.
type Query func(ctx context.Context, target, stmt string) ([][]string, error)

// Vindex types that, as a table's primary vindex, send equal values of its
// column to the same shard. Each was checked in the Vitess v0.21.1 source
// (go/vt/vtgate/vindexes), the version vttestserver v21.0.1 runs: IsUnique is
// true, NeedsVCursor is false, and Map computes the keyspace ID from the value
// alone, with no lookup table, parameters or state. They split by what "equal"
// means to them, which must be what it means to MySQL for the column:
//
//   - numericVindexTypes convert the value with ToCastUint64 (hash.go,
//     numeric.go, reverse_bits.go), so '01' and 1 land together. They prove
//     placement for integer columns only.
//   - byteVindexTypes hash the value's bytes (binary.go:95 ToBytes,
//     binarymd5.go:94, xxhash.go:97) or a function of them (unicode_loose_*:
//     unicodeHash in unicode.go). Equal bytes land together, but MySQL also
//     calls different bytes equal under a case- or accent-insensitive
//     collation, or under PAD SPACE ('a' = 'a '). They prove placement only
//     for columns compared byte by byte: VARBINARY, or VARCHAR with the NO PAD
//     binary collation utf8mb4_0900_bin.
//
// unicode_loose_* folds case with Vitess's own collator; nothing shows that
// this matches a MySQL collation (0900_ai_ci also folds accents), so a
// case-insensitive column is refused whatever its vindex. Left out entirely, so
// they fail closed: lookup vindexes (they use a vcursor and cannot be primary),
// "null", "numeric_static_map" (its mapping comes from a parameter file),
// "region_*", "cfc", "multicol", and any type added after v21.
//
// Invariant 6: only proven (type, vindex) pairs make a per-shard unique index
// global.
// guard: sharding-vindex-types-proven tests=^TestSource_KeyColumnNotUniqueFailsClosed$
var (
	// The lists name each type once; the tests repeat the names.
	numericVindexTypes = []string{"hash", "numeric", "reverse_bits"} //nolint:goconst // see above
	byteVindexTypes    = []string{
		"binary", "binary_md5", "unicode_loose_md5", "unicode_loose_xxhash", "xxhash", //nolint:goconst // see above
	}
	integerTypes = []string{"tinyint", "smallint", "mediumint", "int", "bigint"} //nolint:goconst // see above
)

// column is what one shard says about a column.
type column struct {
	notNull   bool
	dataType  string
	collation string
}

// shard is what one shard says about the table.
type shard struct {
	name    string
	columns map[string]column
	// uniqueAlone holds columns with a UNIQUE or PRIMARY index on them alone.
	uniqueAlone map[string]bool
	primaryKey  []string
}

// Table is what the database says about a table's keys, read from every shard
// of the keyspace at its primary. Column names are compared
// case-insensitively, as MySQL does.
type Table struct {
	Keyspace string
	Name     string
	// PrimaryKey is the primary key's columns in index order, as the
	// database spells them; empty if the table has none. Load fails unless
	// every shard has the same primary key.
	PrimaryKey []string
	shards     []shard
	// vindexColumn and vindexType are the table's primary vindex, when it is on
	// one column (lower case); "" otherwise or in an unsharded keyspace.
	vindexColumn string
	vindexType   string
}

// Load reads the keys of table in keyspace. The columns and indexes are read
// from every shard, each at its primary: vtgate sends an information_schema
// query to one arbitrary shard at the session's tablet type, and a DDL is
// applied shard by shard, so one shard's answer says nothing about the
// others, and a replica can lag. Load fails if the shard list, the table on
// any shard or any lookup cannot be read, so that callers fail closed.
func Load(ctx context.Context, query Query, keyspace, table string) (Table, error) {
	q := withRetries(query)
	t := Table{Keyspace: keyspace, Name: table}
	ksTarget := keyspace + "@primary"
	name := quoteString(table)

	shardRows, err := q(ctx, ksTarget, "show vitess_shards")
	if err != nil {
		return t, fmt.Errorf("read the shards of keyspace %s: %w", keyspace, err)
	}
	for _, r := range shardRows {
		if len(r) > 0 && strings.HasPrefix(r[0], keyspace+"/") {
			t.shards = append(t.shards, shard{name: strings.TrimPrefix(r[0], keyspace+"/")})
		}
	}
	if len(t.shards) == 0 {
		return t, fmt.Errorf("keyspace %s has no shards in show vitess_shards", keyspace)
	}

	// Invariant 6: every shard is read, at its primary; one shard without the
	// index makes the column not unique.
	// guard: keys-read-from-every-shard tests=^TestSource_IndexMissingOnOneShardFailsClosed$
	for i := range t.shards {
		sh := &t.shards[i]
		target := keyspace + ":" + sh.name + "@primary"
		sh.columns = map[string]column{}
		sh.uniqueAlone = map[string]bool{}

		cols, err := q(ctx, target, "select column_name, is_nullable, data_type, collation_name "+
			"from information_schema.columns where table_schema = database() and table_name = "+name)
		if err != nil {
			return t, fmt.Errorf("read the columns of %s on shard %s: %w", table, sh.name, err)
		}
		if len(cols) == 0 {
			return t, fmt.Errorf("table %s not found on shard %s of keyspace %s", table, sh.name, keyspace)
		}
		for _, c := range cols {
			if len(c) < 4 {
				return t, fmt.Errorf("read the columns of %s on shard %s: unexpected row %q", table, sh.name, c)
			}
			sh.columns[strings.ToLower(c[0])] = column{
				notNull:   strings.EqualFold(c[1], "NO"),
				dataType:  strings.ToLower(c[2]),
				collation: strings.ToLower(c[3]),
			}
		}

		idx, err := q(ctx, target, "select index_name, non_unique, seq_in_index, column_name "+
			"from information_schema.statistics where table_schema = database() and table_name = "+name+
			" order by index_name, seq_in_index")
		if err != nil {
			return t, fmt.Errorf("read the indexes of %s on shard %s: %w", table, sh.name, err)
		}
		if err := sh.readIndexes(table, idx); err != nil {
			return t, err
		}

		if i == 0 {
			t.PrimaryKey = sh.primaryKey
		} else if !slices.Equal(t.PrimaryKey, sh.primaryKey) {
			return t, fmt.Errorf("table %s has primary key (%s) on shard %s and (%s) on shard %s",
				table, strings.Join(t.PrimaryKey, ", "), t.shards[0].name, strings.Join(sh.primaryKey, ", "), sh.name)
		}
	}

	if len(t.shards) > 1 {
		vindexes, err := q(ctx, ksTarget, "show vschema vindexes on "+quoteIdent(table))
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
			if col := strings.ToLower(strings.TrimSpace(v[0])); col != "" && !strings.Contains(col, ",") {
				t.vindexColumn = col
				t.vindexType = strings.ToLower(v[2])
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
	return func(ctx context.Context, target, stmt string) ([][]string, error) {
		var err error
		for i := 0; i < attempts; i++ {
			var rows [][]string
			if rows, err = q(ctx, target, stmt); err == nil {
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

func (sh *shard) readIndexes(table string, rows [][]string) error {
	type index struct {
		unique bool
		cols   []string
	}
	indexes := map[string]*index{}
	for _, r := range rows {
		if len(r) < 4 {
			return fmt.Errorf("read the indexes of %s on shard %s: unexpected row %q", table, sh.name, r)
		}
		nonUnique, err := strconv.Atoi(r[1])
		if err != nil {
			return fmt.Errorf("read the indexes of %s on shard %s: non_unique %q: %w", table, sh.name, r[1], err)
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
			sh.primaryKey = ix.cols
		}
		if ix.unique && len(ix.cols) == 1 {
			sh.uniqueAlone[strings.ToLower(ix.cols[0])] = true
		}
	}

	return nil
}

// Unique reports whether column identifies at most one row of the table
// across the keyspace. If not, the reason says why, for an error message.
//
// On every shard the column needs a UNIQUE or PRIMARY index on it alone and
// NOT NULL. In an unsharded keyspace that is enough: the unique index, the
// equality the destination deletes by and the snapshot's keyset paging all
// use the column's own collation, so values the index keeps apart are also
// apart, and strictly ordered, for paging. In a sharded keyspace the unique
// index holds per shard only, so the table's primary vindex must also be on
// the column and of a type whose idea of equal values matches MySQL's for the
// column's type and collation (see byteVindexTypes). The vindex is never proof
// on its own.
func (t Table) Unique(columnName string) (bool, string) {
	col := strings.ToLower(columnName)
	var c column
	for i, sh := range t.shards {
		sc, ok := sh.columns[col]
		switch {
		case !ok:
			return false, fmt.Sprintf("table %s has no column %q on shard %s", t.Name, columnName, sh.name)
		case !sh.uniqueAlone[col]:
			return false, fmt.Sprintf("column %q of table %s has no UNIQUE or PRIMARY KEY index on it alone on shard %s",
				columnName, t.Name, sh.name)
		case !sc.notNull:
			return false, fmt.Sprintf("column %q of table %s is nullable on shard %s (NULLs repeat under a unique index)",
				columnName, t.Name, sh.name)
		case i > 0 && sc != c:
			return false, fmt.Sprintf("column %q of table %s has type %s/%s on shard %s and %s/%s on shard %s",
				columnName, t.Name, c.dataType, c.collation, t.shards[0].name, sc.dataType, sc.collation, sh.name)
		}
		c = sc
	}
	if len(t.shards) <= 1 {
		return true, ""
	}

	perShard := fmt.Sprintf("column %q of table %s is unique per shard only: keyspace %s has %d shards and ",
		columnName, t.Name, t.Keyspace, len(t.shards))
	if t.vindexColumn != col {
		return false, perShard + "the table's primary vindex is not on that column alone"
	}
	switch {
	case slices.Contains(integerTypes, c.dataType):
		if !slices.Contains(numericVindexTypes, t.vindexType) {
			return false, perShard + fmt.Sprintf("its primary vindex %q is not one that places integer values by number "+
				"(%s)", t.vindexType, strings.Join(numericVindexTypes, ", "))
		}
	case byteExact(c):
		if !slices.Contains(byteVindexTypes, t.vindexType) {
			return false, perShard + fmt.Sprintf("its primary vindex %q is not one that places values by their bytes "+
				"(%s)", t.vindexType, strings.Join(byteVindexTypes, ", "))
		}
	default:
		return false, perShard + fmt.Sprintf("the column is %s with collation %q, under which different bytes can be "+
			"equal ('a' = 'A', or 'a' = 'a '), while the vindex hashes bytes, so equal values can sit on two shards; "+
			"use an integer column, VARBINARY, or VARCHAR with collation utf8mb4_0900_bin", c.dataType, c.collation)
	}

	return true, ""
}

// byteExact reports whether MySQL compares the column byte by byte: no
// case or accent folding and NO PAD (CHAR and BINARY pad, so they are out).
func byteExact(c column) bool {
	return c.dataType == "varbinary" || (c.dataType == "varchar" && c.collation == "utf8mb4_0900_bin") //nolint:goconst // as above
}

// Fix is the remedy every refusal names until multi-column keys land.
const Fix = "use a table or ordering column with a single-column unique key (UNIQUE or PRIMARY KEY on that column " +
	"alone, NOT NULL; in a sharded keyspace also the table's primary vindex, on an integer column with vindex hash, " +
	"numeric or reverse_bits, or on a VARBINARY or utf8mb4_0900_bin VARCHAR column with vindex binary, binary_md5, " +
	"xxhash or unicode_loose_*); multi-column keys are tracked in " +
	"https://github.com/conduitio-labs/conduit-connector-vitess/issues/43"

// quoteString returns s as a MySQL string literal.
func quoteString(s string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(s) + "'"
}

// quoteIdent returns s as a MySQL identifier.
func quoteIdent(s string) string {
	return "`" + strings.ReplaceAll(s, "`", "``") + "`"
}
