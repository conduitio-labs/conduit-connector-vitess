// Copyright © 2022 Meroxa, Inc.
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

package writer

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/doug-martin/goqu/v9"
	"github.com/doug-martin/goqu/v9/exp"

	"github.com/conduitio-labs/conduit-connector-vitess/columntypes"
	"github.com/conduitio-labs/conduit-connector-vitess/source/iterator"

	// we need the import to work with the mysql dialect.
	_ "github.com/doug-martin/goqu/v9/dialect/mysql"
)

const (
	// metadata related.
	metadataTable = "vitess.table"
)

// Writer implements a writer logic for Vitess destination.
type Writer struct {
	db          *sql.DB
	table       string
	keyColumn   string
	columnTypes map[string]string
	checkKey    func(ctx context.Context, table, column string) error
	forgetKey   func(table, column string)
}

// Params is an incoming params for the NewWriter function.
type Params struct {
	DB        *sql.DB
	Table     string
	KeyColumn string
	// CheckKey returns an error if column does not identify one row of table.
	// The writer calls it before every delete, and before every upsert that
	// updates by key. Nil skips the check (tests only).
	CheckKey func(ctx context.Context, table, column string) error
	// ForgetKey, if set, is called when a statement by column on table fails,
	// so that CheckKey reads the table's keys again before the next write.
	ForgetKey func(table, column string)
}

// NewWriter creates new instance of the Writer.
func NewWriter(ctx context.Context, params Params) (*Writer, error) {
	writer := &Writer{
		db:        params.DB,
		table:     params.Table,
		keyColumn: params.KeyColumn,
		checkKey:  params.CheckKey,
		forgetKey: params.ForgetKey,
	}

	columnTypes, err := columntypes.GetColumnTypes(ctx, writer.db, writer.table)
	if err != nil {
		return nil, fmt.Errorf("get column types: %w", err)
	}
	writer.columnTypes = columnTypes

	return writer, nil
}

// Write writes a opencdc.Record into a Destination.
func (w *Writer) Write(ctx context.Context, record opencdc.Record) error {
	if record.Operation == opencdc.OperationDelete {
		return w.delete(ctx, record)
	}

	return w.upsert(ctx, record)
}

// Close closes the underlying db connection.
func (w *Writer) Close() error {
	return w.db.Close()
}

// upsert inserts or updates a record. If the record.Key is not empty the method
// will try to update the existing row, otherwise, it will plainly append a new row.
func (w *Writer) upsert(ctx context.Context, record opencdc.Record) error {
	tableName := w.getTableName(record.Metadata)
	payload, err := w.structurizeData(record.Payload.After)
	if err != nil {
		return fmt.Errorf("structurize payload: %w", err)
	}

	payload, err = columntypes.ConvertStructureData(w.columnTypes, payload)
	if err != nil {
		return fmt.Errorf("convert structure data: %w", err)
	}

	// if payload is empty return empty payload error
	if payload == nil {
		return ErrEmptyPayload
	}

	key, err := w.structurizeData(record.Key)
	if err != nil {
		// if the key is not structured, we simply ignore it
		// we'll try to insert just a payload in this case
		sdk.Logger(ctx).Debug().Msgf("structurize key during upsert: %v", err)
	}

	keyColumn, err := w.getKeyColumn(key)
	if err != nil {
		return fmt.Errorf("get key column: %w", err)
	}

	// if the record doesn't contain the key, insert the key if it's not empty
	if _, ok := payload[keyColumn]; !ok {
		if _, ok := key[keyColumn]; ok {
			payload[keyColumn] = key[keyColumn]
		}
	}

	columns, values := w.extractColumnsAndValues(payload)

	// Invariant 6: an upsert by key updates the one row with that key; by a
	// column that repeats it would add a row and leave the old one.
	if _, byKey := payload[keyColumn]; byKey && w.checkKey != nil {
		if err := w.checkKey(ctx, tableName, keyColumn); err != nil {
			return err
		}
	}

	query, err := w.buildUpsertQuery(tableName, keyColumn, columns, values)
	if err != nil {
		return fmt.Errorf("build upsert query: %w", err)
	}

	keyValue, byKey := payload[keyColumn]
	if !byKey {
		// No key: a plain insert, which cannot duplicate a key.
		if _, err := w.db.ExecContext(ctx, query); err != nil {
			return fmt.Errorf("exec insert: %w", err)
		}

		return nil
	}

	return w.inTx(ctx, tableName, keyColumn, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, query); err != nil {
			return fmt.Errorf("exec upsert: %w", err)
		}

		// Invariant 6: INSERT ... ON DUPLICATE KEY UPDATE updates the row
		// only while the key column has a unique index. If the index was
		// dropped since it was checked, the statement adds a second row with
		// the key instead. Count the rows with the key, with a locking read
		// in the same transaction, and roll back if there is more than one,
		// so no duplicate is ever committed, whatever the index state.
		// guard: destination-upsert-verifies-one-row tests=^TestDestination_UniqueIndexDroppedMidRunKeepsOneRow$
		n, err := w.countKey(ctx, tx, tableName, keyColumn, keyValue)
		if err != nil {
			return err
		}
		if n > 1 {
			return duplicateRowsError(tableName, keyColumn, keyValue, n, "upsert")
		}

		return nil
	})
}

// inTx runs fn in a transaction and commits it, or rolls it back if fn or
// the commit fails. A failure also makes the key checker read the table's
// keys again before the next write: a schema change is one cause.
func (w *Writer) inTx(ctx context.Context, table, keyColumn string, fn func(*sql.Tx) error) error {
	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		w.forget(table, keyColumn)

		return err
	}
	if err := tx.Commit(); err != nil {
		w.forget(table, keyColumn)

		return fmt.Errorf("commit: %w", err)
	}

	return nil
}

// countKey counts, with a locking read, the rows of table whose keyColumn is
// keyValue.
func (w *Writer) countKey(ctx context.Context, tx *sql.Tx, table, keyColumn string, keyValue any) (int, error) {
	query, _, err := goqu.Dialect("mysql").From(table).
		Select(goqu.COUNT(goqu.Star())).
		Where(goqu.Ex{keyColumn: keyValue}).
		ForUpdate(exp.Wait).
		ToSQL()
	if err != nil {
		return 0, fmt.Errorf("construct count query: %w", err)
	}
	var n int
	if err := tx.QueryRowContext(ctx, query).Scan(&n); err != nil {
		return 0, fmt.Errorf("count rows by key: %w", err)
	}

	return n, nil
}

// CodeDuplicateKeyRows is returned when a write would leave, or found, more
// than one row with the record's key; the write is rolled back.
const CodeDuplicateKeyRows = "vitess.destination.duplicate_key_rows"

func duplicateRowsError(table, keyColumn string, keyValue any, n int, op string) error {
	return &iterator.CodedError{
		Code: CodeDuplicateKeyRows,
		Path: "keyColumn",
		Message: fmt.Sprintf("the %s of table %s by %s = %v found %d rows with that key, so the column does not "+
			"identify one row (was its unique index dropped?); the %s was rolled back", op, table, keyColumn, keyValue, n, op),
		Fix: "restore the UNIQUE index on the key column, remove the duplicate rows, and restart the pipeline",
	}
}

// delete deletes records by a key. First it looks in the opencdc.Record.Key,
// if it doesn't find a key there it will use the default configured value for a key.
func (w *Writer) delete(ctx context.Context, record opencdc.Record) error {
	tableName := w.getTableName(record.Metadata)

	key, err := w.structurizeData(record.Key)
	if err != nil {
		return fmt.Errorf("structurize key: %w", err)
	}

	keyColumn, err := w.getKeyColumn(key)
	if err != nil {
		return fmt.Errorf("get key column: %w", err)
	}

	// return an error if we didn't find a value for the key
	keyValue, ok := key[keyColumn]
	if !ok {
		return ErrEmptyKey
	}

	// Invariant 6: a delete by a column that repeats removes every row that
	// shares the value.
	if w.checkKey != nil {
		if err := w.checkKey(ctx, tableName, keyColumn); err != nil {
			return err
		}
	}

	query, err := w.buildDeleteQuery(tableName, keyColumn, keyValue)
	if err != nil {
		return fmt.Errorf("build delete query: %w", err)
	}

	return w.inTx(ctx, tableName, keyColumn, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, query)
		if err != nil {
			return fmt.Errorf("exec delete: %w", err)
		}

		// Invariant 6: a delete by key removes one row. More than one means
		// the column no longer identifies one row; roll back.
		// guard: destination-delete-verifies-one-row tests=^TestDestination_UniqueIndexDroppedMidRunKeepsOneRow$
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("rows deleted: %w", err)
		}
		if n > 1 {
			return duplicateRowsError(tableName, keyColumn, keyValue, int(n), "delete")
		}

		return nil
	})
}

// buildUpsertQuery generates an SQL INSERT ON DUPLICATE KEY UPDATE statement query,
// based on the provided table, keyColumn, columns and values.
func (w *Writer) buildUpsertQuery(table string, keyColumn string, columns []string, values []any) (string, error) {
	if len(columns) != len(values) {
		return "", ErrColumnsValuesLenMismatch
	}

	var (
		cols       = make([]any, len(columns))
		record     = make(map[string]any, len(columns))
		keyEntered = false
	)

	for i := 0; i < len(columns); i++ {
		cols[i] = columns[i]

		if columns[i] != keyColumn {
			record[columns[i]] = values[i]

			continue
		}

		keyEntered = true
	}

	queryBuilder := goqu.Dialect("mysql").
		Insert(table).
		Cols(cols...).
		Vals(values)

	if keyEntered {
		queryBuilder = queryBuilder.OnConflict(goqu.DoUpdate(keyColumn, record))
	}

	sql, _, err := queryBuilder.ToSQL()
	if err != nil {
		return "", fmt.Errorf("construct insert query: %w", err)
	}

	// goqu creates an insert query with IGNORE when the dialect is MySQL,
	// so we need to remove it.
	// todo: fix this when the https://github.com/doug-martin/goqu/issues/271 is resolved.
	return strings.ReplaceAll(sql, "IGNORE ", ""), nil
}

// buildDeleteQuery generates an SQL DELETE statement query,
// based on the provided table, keyColumn and keyValue.
func (w *Writer) buildDeleteQuery(table string, keyColumn string, keyValue any) (string, error) {
	query, _, err := goqu.Dialect("mysql").
		Delete(table).
		Where(goqu.Ex{
			keyColumn: keyValue,
		}).
		ToSQL()
	if err != nil {
		return "", fmt.Errorf("construct delete query: %w", err)
	}

	return query, nil
}

// forget tells the key checker that a statement on table by column failed.
func (w *Writer) forget(table, column string) {
	if w.forgetKey != nil {
		w.forgetKey(table, column)
	}
}

// getTableName returns either the records metadata value for table
// or the default configured value for table.
func (w *Writer) getTableName(metadata map[string]string) string {
	tableName, ok := metadata[metadataTable]
	if !ok {
		return w.table
	}

	return strings.ToLower(tableName)
}

// getKeyColumn returns either the first key within the Key structured data
// or the default key configured value for key.
func (w *Writer) getKeyColumn(key opencdc.StructuredData) (string, error) {
	if len(key) > 1 {
		return "", ErrCompositeKeysNotSupported
	}

	for k := range key {
		return strings.ToLower(k), nil
	}

	return strings.ToLower(w.keyColumn), nil
}

// structurizeData converts opencdc.Data to opencdc.StructuredData.
func (w *Writer) structurizeData(data opencdc.Data) (opencdc.StructuredData, error) {
	if data == nil || len(data.Bytes()) == 0 {
		return nil, nil //nolint:nilnil // this is fine.
	}

	structuredData := make(opencdc.StructuredData)
	if err := json.Unmarshal(data.Bytes(), &structuredData); err != nil {
		return nil, fmt.Errorf("unmarshal data into structured data: %w", err)
	}

	// convert keys to lower case
	structuredDataLower := make(opencdc.StructuredData)
	for key, value := range structuredData {
		if parsedValue, ok := value.(map[string]any); ok {
			jsonValue, err := json.Marshal(parsedValue)
			if err != nil {
				return nil, fmt.Errorf("marshal map into json: %w", err)
			}

			structuredDataLower[strings.ToLower(key)] = string(jsonValue)

			continue
		}

		structuredDataLower[strings.ToLower(key)] = value
	}

	return structuredDataLower, nil
}

// extractColumnsAndValues turns the payload into slices of
// columns and values for inserting into Vitess.
func (w *Writer) extractColumnsAndValues(payload opencdc.StructuredData) ([]string, []any) {
	var (
		columns []string
		values  []any
	)

	for key, value := range payload {
		columns = append(columns, key)
		values = append(values, value)
	}

	return columns, values
}
