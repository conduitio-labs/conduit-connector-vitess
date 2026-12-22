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

package iterator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/conduitio-labs/conduit-connector-vitess/columntypes"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/doug-martin/goqu/v9"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/proto/vtgate"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vtgate/vtgateconn"

	// we need the goqu/v9/dialect/mysql to work with the mysql dialect.
	_ "github.com/doug-martin/goqu/v9/dialect/mysql"
	// we need the grpcvtctlclient to interact with the vtctl client via gRPC.
	_ "vitess.io/vitess/go/vt/vtctl/grpcvtctlclient"
)

const (
	// defaultInitialGtid is the default gtid to start with.
	defaultInitialGtid = "current"
	// defaultVtctlCommandTimeout is the default action timeout for any vtctl command.
	defaultVtctlCommandTimeout = time.Second * 5
)

// cdc is an implementation of a CDC iterator for Vitess.
type cdc struct {
	reader vtgateconn.VStreamReader
	// fields contains all fields that vstream returns,
	// fields can change, for example, the field type can change,
	// and storing the fields here we can handle this.
	fields  []*query.Field
	records chan opencdc.Record
	errCh   chan error
	stopCh  chan struct{}
	// done is closed when the context the iterator was opened with is
	// cancelled; nil (never closes) for an iterator built without one.
	done   <-chan struct{}
	cancel context.CancelFunc
	// ctxErr returns why the stream context ended (nil while it is live).
	ctxErr func() error
	// exited is closed when the listener returns; nil for an iterator whose
	// listener was never started.
	exited chan struct{}
	// failed is the error that stopped the stream, once the reader saw it.
	// Only the goroutine that reads the iterator (HasNext, Next) touches it.
	failed error
	// pendingRows are the ROW events of the transaction being read, in order;
	// only the listen goroutine touches it.
	pendingRows []pendingRow
	// recheckKeys re-reads the table's keys and returns a coded error if the
	// key column no longer identifies one row (see Combined.checkKeys); nil
	// in tests that do not need it.
	recheckKeys func(context.Context) error
	// recheckDue is set by a DDL or FIELD event: the table's schema may have
	// changed, so the keys are checked again before the next ROW event.
	// Only the listen goroutine touches it.
	recheckDue     bool
	table          string
	keyColumn      string
	orderingColumn string
	position       *Position
}

// cdcParams is incoming params for the newCDC function.
type cdcParams struct {
	Conn           *vtgateconn.VTGateConn
	Address        string
	Keyspace       string
	Table          string
	TabletType     string
	KeyColumn      string
	OrderingColumn string
	Columns        []string
	Position       *Position
	// RecheckKeys, if set, is run before the first ROW event after a DDL or
	// FIELD event.
	RecheckKeys func(context.Context) error
}

// newCDC creates new instance of the CDC.
func newCDC(ctx context.Context, params cdcParams) (*cdc, error) {
	// The stream lives on its own context, derived from the one the iterator
	// is opened with: the SDK cancels that at Teardown, and Stop cancels this
	// one, so the stream and its listener end either way.
	streamCtx, cancel := context.WithCancel(ctx)

	cdc := &cdc{
		records:        make(chan opencdc.Record, defaultRecordsBufferSize),
		errCh:          make(chan error, 1),
		stopCh:         make(chan struct{}, 1),
		table:          params.Table,
		keyColumn:      params.KeyColumn,
		orderingColumn: params.OrderingColumn,
		position:       params.Position,
		recheckKeys:    params.RecheckKeys,
		done:           streamCtx.Done(),
		cancel:         cancel,
		ctxErr:         streamCtx.Err,
		exited:         make(chan struct{}),
	}

	// Invariant 2: change capture starts at an explicit GTID. "current" in a
	// position resumes from whatever "current" is after a restart (#172, #176),
	// so there is no fallback to it: a caller without a position is a bug.
	if cdc.position == nil || len(cdc.position.ShardGtids) == 0 {
		cancel()

		return nil, &CodedError{
			Code:    CodePositionMissingGTID,
			Message: "the change stream needs a start position with a GTID for every shard, and got none",
			Fix:     "this is a bug in the connector: report it with the pipeline configuration",
		}
	}

	if err := cdc.setupVStream(streamCtx, params); err != nil {
		cancel()

		return nil, fmt.Errorf("setup vstream: %w", err)
	}

	go cdc.listen(streamCtx)

	return cdc, nil
}

// HasNext returns a bool indicating whether the iterator has the next record to return or not.
//
// It reports a failure of the stream as well. The SDK reads a source by calling
// HasNext and only then Next, and an error that only Next returned would never
// be seen: the stream would be dead, HasNext would say false for ever, and Read
// would back off for ever instead of failing (invariant 3).
//
// Once the stream context has ended, HasNext waits for the listener to return
// before it answers, so a reader sees the records the listener still had and
// then the reason the stream ended, never "nothing yet" in between (#191). The
// wait is short: a cancelled stream's Recv returns, and a listener blocked on a
// send gives up when the context ends (cdc-listener-ends-on-context-cancel).
func (c *cdc) HasNext(context.Context) (bool, error) {
	// Records that arrived before the failure are delivered first.
	if len(c.records) > 0 {
		return true, nil
	}

	// Invariant 3: after a stop, every record the listener queued is read
	// before the stop error. Without the wait, HasNext could answer false
	// between the cancellation and the listener's report, and a reader that
	// takes false after a stop as the end (passthrough mode, sdk.batch.size 0)
	// saw a backoff instead of the clean stop.
	// guard: cdc-hasnext-waits-for-listener-after-stop tests=^TestCDC_HasNextAfterStopWaitsForTheListener$
	if c.exited != nil && c.isDone() {
		<-c.exited

		// The listener can still queue a record after the cancellation: its
		// send picks at random between a free slot and the closed context.
		// guard: cdc-hasnext-rechecks-records-after-listener tests=^TestCDC_HasNextAfterStopWaitsForTheListener$
		if len(c.records) > 0 {
			return true, nil
		}
	}

	// guard: cdc-hasnext-reports-stream-error tests=^TestCombined_HasNextReportsStreamError$
	if err := c.streamFailure(); err != nil {
		return false, err
	}

	return false, nil
}

// streamFailure returns the error that stopped the stream, if any. The error
// is kept, so every later call returns it too: the stream never comes back.
func (c *cdc) streamFailure() error {
	if c.failed != nil {
		return c.failed
	}

	select {
	case err := <-c.errCh:
		c.failed = err

		return err
	default:
		return nil
	}
}

// Next returns the next record.
func (c *cdc) Next(ctx context.Context) (opencdc.Record, error) {
	// Records that arrived before a failure come out before the failure.
	select {
	case record := <-c.records:
		return record, nil
	default:
	}

	if c.failed != nil {
		return opencdc.Record{}, c.failed
	}

	select {
	case <-ctx.Done():
		return opencdc.Record{}, ctx.Err()

	case err := <-c.errCh:
		c.failed = err

		return opencdc.Record{}, err

	case record := <-c.records:
		return record, nil
	}
}

// Stop does nothing.
func (c *cdc) Stop(ctx context.Context) error {
	sdk.Logger(ctx).Debug().Msgf("stop cdc iterator")

	// guard: cdc-stop-cancels-stream tests=^TestCDC_StopEndsTheListenerAndIsRepeatable$
	if c.cancel != nil {
		c.cancel() // closes the stream, so the listener's Recv returns
	}

	// Non-blocking: the listener may have exited already (its context was
	// cancelled, or the stream failed), and a second Stop must not hang.
	select {
	case c.stopCh <- struct{}{}:
	default:
	}

	return nil
}

// setupVStream opens a connection to a vtgate and create a VStream reader.
// The method returns the connection, the VStream reader and a gtid.
func (c *cdc) setupVStream(ctx context.Context, params cdcParams) error {
	vgtid := &binlogdata.VGtid{
		ShardGtids: c.position.ShardGtids,
	}

	ruleFilter, err := c.constructRuleFilter(params.Table, params.OrderingColumn, params.Columns)
	if err != nil {
		return fmt.Errorf("construct rule filter: %w", err)
	}

	filter := &binlogdata.Filter{
		Rules: []*binlogdata.Rule{{
			Match:  params.Table,
			Filter: ruleFilter,
		}},
	}

	tabletType, err := vstreamTabletType(params.TabletType)
	if err != nil {
		return err
	}

	reader, err := params.Conn.VStream(ctx, tabletType, vgtid, filter, &vtgate.VStreamFlags{
		MinimizeSkew: false,
	})
	if err != nil {
		return fmt.Errorf("create vstream reader: %w", err)
	}
	c.reader = reader

	return nil
}

// constructRuleFilter constructs an SQL query for the binlogdata.Filter.Rules.
func (c *cdc) constructRuleFilter(table, orderingColumn string, columns []string) (string, error) {
	selectDataset := goqu.Dialect("mysql").Select()

	if len(columns) > 0 {
		keyColumnPresent := false
		// add one to the capacity to have a space for the keyColumn
		// if it's not present in the columns list.
		cols := make([]any, 0, len(columns)+1)
		for i := 0; i < len(columns); i++ {
			if columns[i] == c.keyColumn {
				keyColumnPresent = true
			}

			cols = append(cols, columns[i])
		}

		if !keyColumnPresent {
			cols = append(cols, c.keyColumn)
		}

		selectDataset = selectDataset.Select(cols...)
	}

	query, _, err := selectDataset.
		From(table).
		Order(goqu.C(orderingColumn).Asc()).
		ToSQL()
	if err != nil {
		return "", fmt.Errorf("construct rule filter query: %w", err)
	}

	return query, nil
}

// listen listens for VStream events.
// If the VStream encountered an error the method will send it to the errCh channel.
// All the data are sent to the records channel.
func (c *cdc) listen(ctx context.Context) {
	if c.exited != nil {
		defer close(c.exited)
	}

	received := false

	for {
		select {
		case <-c.stopCh:
			// Stop cancelled the stream too: say so, or a HasNext after the
			// stop would find neither a record nor a reason (#191).
			// guard: cdc-listener-reports-stop-signal tests=^TestCDC_HasNextAfterStopWaitsForTheListener$
			c.reportStopped()

			return

		default:
			events, err := c.reader.Recv()
			if err != nil {
				// The stream context ended: at Teardown that is the shutdown
				// and nobody reads this. Anywhere else (a caller whose context
				// ended) a later HasNext must report it, not stall for ever.
				if c.isDone() {
					c.reportStopped()

					return
				}

				c.errCh <- c.streamError(received, err)

				return
			}

			received = true

			for _, event := range events {
				switch eventType := event.Type; {
				case eventType == binlogdata.VEventType_VGTID && len(c.pendingRows) > 0:
					// The VGTID closes the transaction: every ROW event since
					// the previous one belongs to it.
					err := c.processTransaction(c.pendingRows, event.Vgtid.ShardGtids)
					c.pendingRows = c.pendingRows[:0]
					if errors.Is(err, ErrStopped) {
						c.reportStopped()

						return
					}

					if err != nil {
						sdk.Logger(ctx).Error().Str("err", err.Error()).Msg("process row event")
						c.errCh <- fmt.Errorf("process row event: %w", err)

						return
					}

				case eventType == binlogdata.VEventType_DDL:
					c.recheckDue = true

				case eventType == binlogdata.VEventType_FIELD:
					c.fields = event.FieldEvent.Fields
					c.recheckDue = true

				case eventType == binlogdata.VEventType_ROW:
					if c.fields == nil {
						// shouldn't happen cause VEventType_FIELD always comes before VEventType_ROW.
						sdk.Logger(ctx).Warn().Msgf("i.fields is nil, skipping the row")

						continue
					}

					// Invariant 6: the key column was unique at Open, but a
					// DDL can drop its index while the stream runs. After a
					// DDL or FIELD event the keys are read again before this
					// row is kept; if the column no longer identifies one
					// row, or the check cannot run, the stream stops with the
					// coded error and nothing from this transaction on is
					// emitted, so no position past the DDL is acked.
					// guard: cdc-rechecks-keys-after-ddl tests=^TestSource_CDC_UniqueIndexDroppedMidRunFailsClosed$
					if c.recheckDue && c.recheckKeys != nil {
						if err := c.recheckKeys(ctx); err != nil {
							// A check cut short by Stop or Teardown is the
							// shutdown, not a refusal.
							if c.isDone() {
								c.reportStopped()

								return
							}
							c.errCh <- err

							return
						}
					}
					c.recheckDue = false

					// Invariant 3: every row event of a transaction is kept
					// until its VGTID. Keeping only the last one dropped the
					// other statements' rows (#171). The list lives on the
					// iterator, not in this loop, because a transaction can
					// span several Recv calls.
					// guard: cdc-keeps-all-row-events tests=^TestCDC_AllRowEventsOfATransactionAreDelivered$
					c.pendingRows = append(c.pendingRows, pendingRow{event: event, fields: c.fields})

				default:
				}
			}
		}
	}
}

// streamError wraps an error of the VStream. A stream that fails before it
// delivered anything did not start from the GTID it was given; the most likely
// cause is that the binary logs holding it were purged ("Cannot replicate
// because the master purged required binary logs"). vtgate hands the client
// that message only in its own log, so the error carries a code and says where
// to look. Invariant 3: the source stops; it never continues from a later GTID.
func (c *cdc) streamError(received bool, err error) error {
	if received {
		return fmt.Errorf("read from vstream: %w", err)
	}

	return &CodedError{
		Code: CodeGTIDUnavailable,
		Message: fmt.Sprintf("the change stream could not start from the saved GTID %s",
			gtidsString(c.position.ShardGtids)),
		Fix: "look for \"purged required binary logs\" in the vtgate and vttablet logs. If the binary logs were purged, " +
			"restart the snapshot (delete and recreate the source connector so it has no position) and raise the binary log retention " +
			"(binlog_expire_logs_seconds) above the snapshot duration; otherwise check that vtgate is reachable",
		Err: err,
	}
}

// gtidsString formats the shard GTIDs for an error message.
func gtidsString(gtids []*binlogdata.ShardGtid) string {
	parts := make([]string, 0, len(gtids))
	for _, g := range gtids {
		parts = append(parts, g.GetShard()+"="+g.GetGtid())
	}

	return strings.Join(parts, ",")
}

// processTransaction emits the records of one transaction, in order, and then
// moves the iterator's position to the GTID the VGTID event reports.
//
// Invariant 2: a record's position is the point to resume from once that record
// is acked. Every record of the transaction except the last carries the GTID
// from before the transaction, so a restart after a partial ack replays the
// transaction (at-least-once, invariant 3) instead of skipping the rest of it
// (#172). Only the last record carries the GTID after the commit: its ack means
// the whole transaction was handled, because acks arrive in order.
// guard: cdc-partial-ack-resumes-before-transaction tests=^TestSource_CDC_RestartAfterPartialTransactionAck$
func (c *cdc) processTransaction(rows []pendingRow, postGtids []*binlogdata.ShardGtid) error {
	type change struct {
		change *binlogdata.RowChange
		fields []*query.Field
	}

	var changes []change
	for _, row := range rows {
		for _, rc := range row.event.RowEvent.RowChanges {
			split, err := c.splitKeyChange(rc, row.fields)
			if err != nil {
				return err
			}

			for _, s := range split {
				changes = append(changes, change{change: s, fields: row.fields})
			}
		}
	}

	// Each row is decoded with the fields that were current when its event
	// arrived; a FIELD event later in the transaction must not re-type it.
	latestFields := c.fields
	defer func() { c.fields = latestFields }()

	preGtids := c.position.ShardGtids
	txGtid := gtidsString(postGtids)
	for i, ch := range changes {
		c.position.ShardGtids = preGtids
		if i == len(changes)-1 {
			c.position.ShardGtids = postGtids
		}

		// guard: cdc-record-positions-unique tests=^TestCDC_EveryRecordHasADistinctPosition$
		// tx_gtid and tx_row make the position of every record unique: the
		// resume GTIDs of the records on either side of a transaction boundary,
		// or of one row changed twice in a transaction, can be equal, and
		// Conduit refuses two records with the same position
		// (pipeline.duplicate_source_position). Resume ignores both.
		c.position.TxGtid, c.position.TxRow = txGtid, i
		c.fields = ch.fields

		if err := c.processRowChange(ch.change); err != nil {
			return err
		}
	}

	// Only transactions with rows for this table get here (see listen): a
	// VGTID without rows does not move the position.
	c.position.ShardGtids = postGtids
	c.position.TxGtid, c.position.TxRow = "", 0

	return nil
}

// splitKeyChange returns the changes to emit for one row change. An update
// that changes the value of the key column becomes two changes: a delete of
// the row under its old key, then a create under the new key. Every other
// change is returned as it is.
//
// A record's Key is built from the row after the change, so a single update
// record for a key change tells a destination that upserts by key to write the
// new key and nothing about the old one: the row under the old key stays at the
// destination for ever (#187). The delete comes first, so a destination that
// applies records in order never holds both rows once the pair is applied, and
// it is never the last record of its transaction, so an ack of the delete alone
// resumes before the transaction and the create is replayed (invariants 2, 3).
//
// The values are compared byte for byte. A change that the column's collation
// treats as equal ('a' to 'A' under a case-insensitive collation) is still
// split: deleting and re-creating the row is correct either way, while missing
// a key change leaves a stale row.
func (c *cdc) splitKeyChange(rc *binlogdata.RowChange, fields []*query.Field) ([]*binlogdata.RowChange, error) {
	if rc.Before == nil || rc.After == nil {
		return []*binlogdata.RowChange{rc}, nil
	}

	keyIdx := slices.IndexFunc(fields, func(f *query.Field) bool { return f.Name == c.keyColumn })
	before := sqltypes.MakeRowTrusted(fields, rc.Before)
	after := sqltypes.MakeRowTrusted(fields, rc.After)

	// Fail closed: without the key column in both images the connector cannot
	// tell whether the key changed. The rule filter always selects the key
	// column (constructRuleFilter), so this is not expected to happen.
	// guard: key-change-undecidable-fails-closed tests=^TestCDC_KeyChangeWithoutKeyColumnFailsClosed$
	if keyIdx < 0 || keyIdx >= len(before) || keyIdx >= len(after) {
		return nil, &CodedError{
			Code: CodeKeyColumnMissing,
			Path: pathKeyColumn,
			Message: fmt.Sprintf("an update on table %s has no value for the key column %q in its row images, "+
				"so the source cannot tell whether it changed the key", c.table, c.keyColumn),
			Fix: "set keyColumn to a column of the table (its name is case-sensitive here) " +
				"and make sure the binary log row image is FULL (binlog_row_image=FULL)",
		}
	}

	// Invariant 6: a key-changing update never reaches the destination as an
	// upsert of the new key alone.
	// guard: key-change-emits-delete-of-old-key tests=^(TestCDC_KeyChangingUpdateDeletesTheOldKey|TestSource_CDC_KeyChangeRemovesTheOldRow)$
	if sameValue(before[keyIdx], after[keyIdx]) {
		return []*binlogdata.RowChange{rc}, nil
	}

	return []*binlogdata.RowChange{
		{Before: rc.Before},
		{After: rc.After},
	}, nil
}

// sameValue reports whether a and b are the same SQL value: both NULL, or both
// not NULL with the same type and bytes.
func sameValue(a, b sqltypes.Value) bool {
	if a.IsNull() || b.IsNull() {
		return a.IsNull() && b.IsNull()
	}

	return a.Type() == b.Type() && bytes.Equal(a.Raw(), b.Raw())
}

// pendingRow is a ROW event waiting for the VGTID that closes its transaction,
// with the fields that applied when it arrived.
type pendingRow struct {
	event  *binlogdata.VEvent
	fields []*query.Field
}

// processRowChange makes the row of change trusted, constructs the resulting
// slice containing all needed sqltypes.Values, transforms it to a opencdc.Record
// and sends the record to the c.records channel.
func (c *cdc) processRowChange(change *binlogdata.RowChange) error {
	var (
		valuesBefore []sqltypes.Value
		valuesAfter  []sqltypes.Value
		operation    = opencdc.OperationCreate
	)

	switch after, before := change.After, change.Before; {
	case after != nil && before != nil:
		operation = opencdc.OperationUpdate
		valuesBefore = sqltypes.MakeRowTrusted(c.fields, before)
		valuesAfter = sqltypes.MakeRowTrusted(c.fields, after)

	case before != nil:
		operation = opencdc.OperationDelete
		valuesAfter = sqltypes.MakeRowTrusted(c.fields, before)

	default:
		valuesAfter = sqltypes.MakeRowTrusted(c.fields, after)
	}

	record, err := c.transformRowsToRecord(valuesBefore, valuesAfter, operation)
	if err != nil {
		return fmt.Errorf("transform rows to record: %w", err)
	}

	// Teardown cancels the Open context. A send into a full channel that
	// nobody reads any more must not keep this goroutine alive.
	select {
	case c.records <- record:
	case <-c.done:
		return ErrStopped
	}

	return nil
}

// transformRowsToRecord transforms after and before of type []sqltypes.Values to a opencdc.Record,
// based on the provided operation.
func (c *cdc) transformRowsToRecord(before, after []sqltypes.Value, operation opencdc.Operation) (opencdc.Record, error) {
	var (
		transformedRowBefore opencdc.StructuredData
		transformedRowAfter  opencdc.StructuredData
		orderingColumnValue  any
		key                  opencdc.StructuredData
		err                  error
	)

	if len(before) > 0 {
		_, _, transformedRowBefore, err = c.transformValuesToNative(before)
		if err != nil {
			return opencdc.Record{}, fmt.Errorf("transform values to native: %w", err)
		}
	}

	if len(after) > 0 {
		key, orderingColumnValue, transformedRowAfter, err = c.transformValuesToNative(after)
		if err != nil {
			return opencdc.Record{}, fmt.Errorf("transform values to native: %w", err)
		}

		// set this in order to avoid the 'same position' error,
		// as the event can have multiple rows under one gtid.
		c.position.LastProcessedElementValue = orderingColumnValue
	}

	sdkPosition, err := c.position.MarshalSDKPosition()
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("marshal position to sdk position: %w", err)
	}

	metadata := make(opencdc.Metadata)
	metadata.SetCreatedAt(time.Now())
	metadata[metadataKeyTable] = c.table

	switch operation {
	case opencdc.OperationCreate:
		return sdk.Util.Source.NewRecordCreate(sdkPosition, metadata, key, transformedRowAfter), nil

	case opencdc.OperationUpdate:
		return sdk.Util.Source.NewRecordUpdate(
			sdkPosition, metadata, key, transformedRowBefore, transformedRowAfter,
		), nil

	case opencdc.OperationDelete:
		return sdk.Util.Source.NewRecordDelete(sdkPosition, metadata, key, nil), nil

	default:
		// shouldn't happen
		return opencdc.Record{}, fmt.Errorf("unknown operation: %q", operation)
	}
}

// transformValuesToNative transforms a provided row to native values.
// The methods returns extracted value for opencdc.Record.Key, ordering column's value,
// transormed row's bytes and an error.
func (c *cdc) transformValuesToNative(row []sqltypes.Value) (opencdc.StructuredData, any, opencdc.StructuredData, error) {
	transformedRow, err := columntypes.TransformValuesToNative(c.fields, row)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("transform row value: %w", err)
	}

	return opencdc.StructuredData{
		c.keyColumn: transformedRow[c.keyColumn],
	}, transformedRow[c.orderingColumn], opencdc.StructuredData(transformedRow), nil
}

// vstreamTabletType resolves the configured tablet type to the enum VStream
// takes. The enum lookup is case-insensitive and knows the aliases ("master").
// A lower-case name used to miss the upper-case map, become UNKNOWN, and be
// routed by vtgate to the primary, so a "replica" configuration streamed from
// the primary. An empty value is primary.
func vstreamTabletType(tabletType string) (topodata.TabletType, error) {
	if tabletType == "" {
		return topodata.TabletType_PRIMARY, nil
	}

	parsed, err := topoproto.ParseTabletType(tabletType)
	if err != nil || parsed == topodata.TabletType_UNKNOWN {
		return topodata.TabletType_UNKNOWN, &CodedError{
			Code: CodeInvalidTabletType, Path: "tabletType",
			Message: fmt.Sprintf("unknown tablet type %q", tabletType),
			Fix:     "set tabletType to a Vitess tablet type: primary, replica or rdonly",
		}
	}

	return parsed, nil
}

// isDone reports whether the context the iterator was opened with is cancelled.
func (c *cdc) isDone() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// reportStopped hands the reason the stream ended to the reader without
// blocking: the stream context ended, and a HasNext after that must say so.
//
// The error is [ErrStopped] joined with the context's error. The SDK treats
// only context.Canceled as a clean stop of a source (conduit-connector-sdk
// runRead): in passthrough mode (sdk.batch.size 0) it reads on a context it
// cancels at Stop, the stream lives on that context, and a bare ErrStopped made
// a graceful stop look like a failure (#178). A context that ended for another
// reason (a deadline) keeps its own error, which the SDK reports as a failure:
// a stream that stopped without a stop must not look like a clean one.
func (c *cdc) reportStopped() {
	err := ErrStopped
	if c.ctxErr != nil {
		if ctxErr := c.ctxErr(); ctxErr != nil {
			// guard: stop-error-is-context-canceled tests=^TestCDC_StopReasonDecidesWhetherItIsClean$
			err = errors.Join(ErrStopped, ctxErr)
		}
	}

	select {
	case c.errCh <- err:
	default:
	}
}
