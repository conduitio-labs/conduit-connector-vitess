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
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/conduitio-labs/conduit-connector-vitess/internal/keycheck"
	"github.com/conduitio-labs/conduit-connector-vitess/source/iterator"
)

const (
	// CodeKeyColumnNotUnique is returned when the destination would delete or
	// upsert by a column that does not identify one row of the target table:
	// a delete by it removes every row sharing the value, and an upsert by it
	// adds a row instead of replacing one. Multi-column keys: #43, #199.
	CodeKeyColumnNotUnique = "vitess.destination.key_column_not_unique"
	// CodeKeyUniquenessUnknown is returned when the target table's keys cannot
	// be read, so the destination cannot prove its key column unique.
	CodeKeyUniquenessUnknown = "vitess.destination.key_uniqueness_unknown"
)

// keyCheckTTL is how long an accepted (table, key column) pair is trusted
// before it is checked again. A DDL that drops the unique index while the
// destination runs is noticed within this time, or at once if a write fails.
const keyCheckTTL = time.Minute

// keyChecker refuses (table, key column) pairs that do not identify one row,
// and remembers the pairs it accepted for ttl. Records can name their own
// table (metadata vitess.table) and key column (the record key), so a pair is
// checked before its first write, not only the configured one at Open, and
// no pair is trusted before it was checked.
type keyChecker struct {
	// open opens a handle on vtgate for a target ("ks:-80@primary"); keycheck
	// reads every shard at its primary.
	open     func(target string) (*sql.DB, error)
	keyspace string

	dbsMu sync.Mutex
	dbs   map[string]*sql.DB

	ttl time.Duration
	now func() time.Time

	mu sync.Mutex
	// okUntil holds, per accepted pair, when it must be checked again.
	okUntil map[string]time.Time
}

func newKeyChecker(open func(target string) (*sql.DB, error), keyspace string) *keyChecker {
	return &keyChecker{
		open: open, keyspace: keyspace, dbs: map[string]*sql.DB{},
		ttl: keyCheckTTL, now: time.Now, okUntil: map[string]time.Time{},
	}
}

// pairOf is the cache key of a (table, key column) pair. The table name is
// kept as given: with lower_case_table_names=0 (the Linux default, and what
// vttestserver v21 runs) "T" and "t" are different tables. Column names are
// case-insensitive in MySQL, so they are folded.
//
// guard: destination-key-cache-exact-table tests=^TestDestination_KeyCacheTableNameIsCaseSensitive$
func pairOf(table, column string) string {
	return table + "\x00" + strings.ToLower(column)
}

// close closes the handles opened for the key checks.
func (k *keyChecker) close() error {
	k.dbsMu.Lock()
	defer k.dbsMu.Unlock()
	var errs []error
	for t, db := range k.dbs {
		errs = append(errs, db.Close())
		delete(k.dbs, t)
	}

	return errors.Join(errs...)
}

func (k *keyChecker) db(target string) (*sql.DB, error) {
	k.dbsMu.Lock()
	defer k.dbsMu.Unlock()
	if db, ok := k.dbs[target]; ok {
		return db, nil
	}
	db, err := k.open(target)
	if err != nil {
		return nil, err
	}
	k.dbs[target] = db

	return db, nil
}

// forget drops an accepted pair, so the next write checks it again. The
// writer calls it when a statement on the pair fails: a schema change is one
// cause, and re-reading the keys costs one Open-time lookup.
func (k *keyChecker) forget(table, column string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.okUntil, pairOf(table, column))
}

// check returns nil if column identifies one row of table, and a coded error
// otherwise, including when that cannot be determined.
func (k *keyChecker) check(ctx context.Context, table, column string) error {
	pair := pairOf(table, column)
	k.mu.Lock()
	defer k.mu.Unlock()
	// Invariant 6: an accepted pair is trusted for ttl only, so an index
	// dropped while the destination runs stops writes within ttl.
	// guard: destination-key-check-expires tests=^TestDestination_UniqueIndexDroppedAfterOpenFailsClosed$
	if until, ok := k.okUntil[pair]; ok && k.now().Before(until) {
		return nil
	}
	delete(k.okUntil, pair)

	// Invariant 6: a destination table whose key uniqueness cannot be read
	// is not written, never assumed unique.
	// guard: destination-key-uniqueness-unknown-fails-closed tests=^TestDestination_KeyUniquenessUnknownFailsClosed$
	t, err := keycheck.Load(ctx, k.query, k.keyspace, table)
	if err != nil {
		return &iterator.CodedError{
			Code: CodeKeyUniquenessUnknown,
			Path: ConfigTable,
			Message: fmt.Sprintf("cannot tell whether column %q identifies one row of table %s in keyspace %s",
				column, table, k.keyspace),
			Fix: "check that the table exists in the keyspace and that the vtgate user can read information_schema " +
				"and run SHOW VSCHEMA VINDEXES and SHOW VITESS_SHARDS; " + keycheck.Fix,
			Err: err,
		}
	}

	// Invariant 6: deletes and upserts go by a column that identifies one
	// row; by a partial key, a delete removes every row that shares it.
	// guard: destination-key-column-not-unique-refused tests=^TestDestination_CompositeKeyFailsClosed$
	if ok, why := t.Unique(column); !ok {
		msg := fmt.Sprintf("the destination deletes and upserts rows of table %s by column %q, which does not "+
			"identify one row: %s", table, column, why)
		if len(t.PrimaryKey) > 1 {
			msg += fmt.Sprintf("; the table's primary key has %d columns (%s)", len(t.PrimaryKey),
				strings.Join(t.PrimaryKey, ", "))
		}

		return &iterator.CodedError{
			Code:    CodeKeyColumnNotUnique,
			Path:    ConfigKeyColumn,
			Message: msg + "; a delete would remove every row sharing the value",
			Fix:     keycheck.Fix,
		}
	}
	k.okUntil[pair] = k.now().Add(k.ttl)

	return nil
}

func (k *keyChecker) query(ctx context.Context, target, stmt string) ([][]string, error) {
	db, err := k.db(target)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, stmt)
	if err != nil {
		return nil, err //nolint:wrapcheck // keycheck wraps it with what it was reading
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return nil, err //nolint:wrapcheck // as above
	}
	var out [][]string
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err //nolint:wrapcheck // as above
		}
		row := make([]string, len(cols))
		for i, v := range vals {
			row[i] = v.String
		}
		out = append(out, row)
	}

	return out, rows.Err() //nolint:wrapcheck // as above
}
