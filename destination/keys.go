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
	"fmt"
	"strings"
	"sync"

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

// keyChecker refuses (table, key column) pairs that do not identify one row,
// and remembers the pairs it accepted. Records can name their own table
// (metadata vitess.table) and key column (the record key), so each new pair is
// checked on first use, not only the configured one at Open.
type keyChecker struct {
	db       *sql.DB
	keyspace string

	mu sync.Mutex
	ok map[string]bool
}

func newKeyChecker(db *sql.DB, keyspace string) *keyChecker {
	return &keyChecker{db: db, keyspace: keyspace, ok: map[string]bool{}}
}

// check returns nil if column identifies one row of table, and a coded error
// otherwise, including when that cannot be determined.
func (k *keyChecker) check(ctx context.Context, table, column string) error {
	pair := strings.ToLower(table) + "\x00" + strings.ToLower(column)
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.ok[pair] {
		return nil
	}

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
	k.ok[pair] = true

	return nil
}

func (k *keyChecker) query(ctx context.Context, stmt string) ([][]string, error) {
	rows, err := k.db.QueryContext(ctx, stmt)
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
