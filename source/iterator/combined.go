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
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"vitess.io/vitess/go/vt/grpcclient"
	"vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/vtgate/grpcvtgateconn"
	"vitess.io/vitess/go/vt/vtgate/vtgateconn"

	"github.com/conduitio-labs/conduit-connector-vitess/internal/keycheck"
	"github.com/conduitio-labs/conduit-connector-vitess/retrydialer"
	"github.com/conduitio/conduit-commons/opencdc"
)

const (
	// defaultRecordsBufferSize is a default value used for the records chan buffer size.
	defaultRecordsBufferSize = 1000

	// metadataKeyTable is a metadata key for table.
	metadataKeyTable = "vitess.table"
)

var (
	// vitessProtocolName is a name of a custom protocol
	// used for register a new Dialer with GRPC authentication.
	// If the GRPC options is not present, the value will be the default "grpc" one.
	vitessProtocolName = "conduit_vitess_grpc"

	once sync.Once
)

// Combined is a combined iterator that contains both snapshot and cdc iterators.
type Combined struct {
	// mu guards snapshot, cdc and stopped: Stop and the read path (HasNext,
	// Next, switchToCDCIterator) run on different goroutines.
	mu        sync.Mutex
	closeOnce sync.Once
	snapshot  *snapshot
	cdc       *cdc
	stopped   bool

	// startGtids is the per-shard GTID set captured before the snapshot began
	// (or read back from the saved position). The switch to CDC starts from it.
	startGtids []*binlogdata.ShardGtid

	// newCDC opens the CDC iterator; a field so a test can stand in for vtgate.
	newCDC func(context.Context, cdcParams) (*cdc, error)

	conn           *vtgateconn.VTGateConn
	address        string
	keyspace       string
	tabletType     string
	table          string
	keyColumn      string
	orderingColumn string
	columns        []string
}

// CombinedParams is an incoming params for the NewCombined function.
type CombinedParams struct {
	Address        string
	Table          string
	KeyColumn      string
	Keyspace       string
	TabletType     string
	OrderingColumn string
	Columns        []string
	BatchSize      int
	Snapshot       bool
	// AllowReplicaLossWindow accepts a snapshot on a non-primary tablet type.
	AllowReplicaLossWindow bool
	Username               string
	Password               string
	MaxRetries             int
	RetryTimeout           time.Duration
	Position               *Position
}

// NewCombined creates new instance of the Combined.
func NewCombined(ctx context.Context, params CombinedParams) (*Combined, error) {
	once.Do(func() {
		registerCustomVitessDialer(params.MaxRetries, params.RetryTimeout, params.Username, params.Password)
	})

	var (
		err      error
		combined = &Combined{
			address:        params.Address,
			keyspace:       params.Keyspace,
			tabletType:     params.TabletType,
			table:          params.Table,
			keyColumn:      params.KeyColumn,
			orderingColumn: params.OrderingColumn,
			columns:        params.Columns,
			newCDC:         newCDC,
		}
	)

	// Invariant 3: a snapshot on a tablet that can lag the one the start GTID
	// is read from can lose changes, so it is refused unless opted in.
	// guard: snapshot-non-primary-refused tests=^TestNewCombined_SnapshotTabletType$
	if err := checkSnapshotTabletType(ctx, params); err != nil {
		return nil, err
	}

	// Invariant 2: a saved position without a start GTID is refused before
	// anything is opened, never resumed with CDC from "now".
	// guard: position-missing-gtid-fails-closed tests=^TestSource_Open_LegacySnapshotPositionFailsClosed$
	if params.Position != nil {
		if err := params.Position.checkStartGTID(); err != nil {
			return nil, err
		}
	}

	combined.conn, err = vtgateconn.DialProtocol(ctx, vitessProtocolName, combined.address)
	if err != nil {
		return nil, fmt.Errorf("vtgateconn dial: %w", err)
	}

	snapshotRuns := params.Snapshot && (params.Position == nil || params.Position.Mode == ModeSnapshot)
	combined.keyColumn, err = combined.checkKeys(ctx, snapshotRuns)
	if err != nil {
		_ = combined.closeConn()

		return nil, err
	}

	switch position := params.Position; {
	case params.Snapshot && (position == nil || position.Mode == ModeSnapshot):
		if position == nil {
			// Invariant 3: capture the start GTID before the first snapshot
			// read. CDC starts from it, so the writes made while the snapshot
			// runs are replayed instead of lost.
			// guard: gtid-captured-before-snapshot tests=^TestSource_Snapshot_ChangesDuringSnapshotArrive$
			combined.startGtids, err = combined.captureGtids(ctx, params.TabletType)
			if err != nil {
				_ = combined.closeConn()

				return nil, err
			}
		} else {
			combined.startGtids = position.ShardGtids
		}

		combined.snapshot, err = newSnapshot(snapshotParams{
			Conn:           combined.conn,
			Keyspace:       params.Keyspace,
			TabletType:     params.TabletType,
			Table:          params.Table,
			KeyColumn:      combined.keyColumn,
			OrderingColumn: params.OrderingColumn,
			Columns:        params.Columns,
			BatchSize:      params.BatchSize,
			Position:       params.Position,
			StartGtids:     combined.startGtids,
			RecheckKeys:    combined.recheckKeys(true),
		})
		if err != nil {
			return nil, fmt.Errorf("init snapshot iterator: %w", err)
		}

	case !params.Snapshot || (position != nil && position.Mode == ModeCDC):
		if position == nil {
			// Invariant 2: start at an explicit GTID, not at "current". A
			// position that says "current" resumes from whatever "current" is
			// after a restart, so a partial ack of the first transaction
			// would skip the rest of it (#172).
			// guard: cdc-only-start-captures-gtid tests=^TestSource_CDC_RestartAfterPartialTransactionAck$
			startGtids, err := combined.captureGtids(ctx, params.TabletType)
			if err != nil {
				_ = combined.closeConn()

				return nil, err
			}

			position = &Position{Mode: ModeCDC, Keyspace: params.Keyspace, ShardGtids: startGtids}
		}

		combined.cdc, err = combined.newCDC(ctx, cdcParams{
			Conn:           combined.conn,
			Address:        params.Address,
			Keyspace:       params.Keyspace,
			TabletType:     params.TabletType,
			Table:          params.Table,
			KeyColumn:      combined.keyColumn,
			OrderingColumn: params.OrderingColumn,
			Columns:        params.Columns,
			Position:       position,
			RecheckKeys:    combined.recheckKeys(false),
		})
		if err != nil {
			return nil, fmt.Errorf("init cdc iterator: %w", err)
		}

	default:
		return nil, fmt.Errorf("invalid position mode %q", params.Position.Mode)
	}

	return combined, nil
}

// iterators returns the current iterators. Exactly one of them is set while
// the combined iterator is running, and none once it is stopped before it had
// any.
func (c *Combined) iterators() (*snapshot, *cdc) {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.snapshot, c.cdc
}

// HasNext returns a bool indicating whether the iterator has the next record to return or not.
// If the underlying snapshot iterator returns false, the combined iterator will try to switch to the cdc iterator.
func (c *Combined) HasNext(ctx context.Context) (bool, error) {
	snap, cdcIter := c.iterators()

	switch {
	case snap != nil:
		hasNext, err := snap.hasNext(ctx)
		if err != nil {
			return false, fmt.Errorf("snapshot has next: %w", err)
		}

		if !hasNext {
			cdcIter, err = c.switchToCDCIterator(ctx)
			if err != nil {
				return false, fmt.Errorf("switch to cdc iterator: %w", err)
			}

			return cdcIter.HasNext(ctx)
		}

		return true, nil

	case cdcIter != nil:
		return cdcIter.HasNext(ctx)

	default:
		// this shouldn't happen
		return false, ErrNoIterator
	}
}

// Next returns the next record.
func (c *Combined) Next(ctx context.Context) (opencdc.Record, error) {
	snap, cdcIter := c.iterators()

	switch {
	case snap != nil:
		return snap.next(ctx)

	case cdcIter != nil:
		return cdcIter.Next(ctx)

	default:
		return opencdc.Record{}, ErrNoInitializedIterator
	}
}

// Stop stops the underlying iterators and closes a database connection.
//
// Stop can run while a Read is in flight (the SDK does not wait for it, see
// ConduitIO/conduit-connector-sdk#449), so it must not race with
// switchToCDCIterator.
func (c *Combined) Stop(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Invariant 7: shutdown never leaks what a concurrent switch is opening.
	// guard: combined-stop-vs-switch tests=^TestCombined_Stop(RacesSwitch|DuringSwitchClosesNewCDC)$
	c.stopped = true

	// The vtgate connection is the Combined's own and outlives both
	// iterators; close it once they are stopped so its goroutines end too.
	defer func() { _ = c.closeConn() }()

	if c.snapshot != nil {
		return c.snapshot.stop(ctx)
	}

	if c.cdc != nil {
		return c.cdc.Stop(ctx)
	}

	return nil
}

// switchToCDCIterator initializes the cdc iterator, and set the snapshot to nil.
// It returns the cdc iterator.
//
// The iterator is opened without holding the lock, because opening dials and
// retries. If Stop ran meanwhile, the new iterator is closed here and the
// switch returns ErrStopped: Stop could not have seen it.
func (c *Combined) switchToCDCIterator(ctx context.Context) (*cdc, error) {
	c.mu.Lock()
	stopped := c.stopped
	c.mu.Unlock()

	if stopped {
		return nil, ErrStopped
	}

	newIter, err := c.newCDC(ctx, cdcParams{
		Conn:           c.conn,
		Address:        c.address,
		Keyspace:       c.keyspace,
		TabletType:     c.tabletType,
		Table:          c.table,
		KeyColumn:      c.keyColumn,
		OrderingColumn: c.orderingColumn,
		Columns:        c.columns,
		// Invariant 3: CDC starts from the GTID captured before the snapshot,
		// not from "current", so the changes made during the snapshot are
		// replayed.
		// guard: switch-starts-cdc-at-start-gtid tests=^TestCombined_SwitchStartsCDCAtStartGTID$
		Position:    &Position{Mode: ModeCDC, Keyspace: c.keyspace, ShardGtids: c.startGtids},
		RecheckKeys: c.recheckKeys(false),
	})
	if err != nil {
		// A switch that lost the race with Stop fails because the connection
		// was closed under it; that is a stop, not an error.
		c.mu.Lock()
		stopped = c.stopped
		c.mu.Unlock()

		if stopped {
			return nil, ErrStopped
		}

		return nil, fmt.Errorf("init cdc iterator: %w", err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	// Invariant 7: a CDC vstream opened after Stop began is closed, not kept.
	// guard: combined-stop-vs-switch tests=^TestCombined_Stop(RacesSwitch|DuringSwitchClosesNewCDC)$
	if c.stopped {
		if err := newIter.Stop(ctx); err != nil {
			return nil, fmt.Errorf("stop cdc iterator opened during stop: %w", err)
		}

		return nil, ErrStopped
	}

	if err := c.snapshot.stop(ctx); err != nil {
		return nil, fmt.Errorf("stop snapshot iterator: %w", err)
	}

	c.cdc = newIter
	c.snapshot = nil

	return newIter, nil
}

// captureGtids reads the executed GTID of every shard, see [captureShardGtids].
func (c *Combined) captureGtids(ctx context.Context, tabletType string) ([]*binlogdata.ShardGtid, error) {
	return captureShardGtids(ctx, c.conn, c.address, c.keyspace, tabletType)
}

// closeConn closes the vtgate connection.
func (c *Combined) closeConn() error {
	c.closeOnce.Do(func() {
		if c.conn != nil {
			c.conn.Close()
		}
	})

	return nil
}

// checkKeys returns the column records are keyed by and refuses, with a
// coded error, a table this source cannot read without losing or merging rows
// (see package keycheck). Uniqueness is read from the database, not taken from
// the configuration, and a table whose keys cannot be read is refused.
//
// The key column is keyColumn if set, else the primary key if it has exactly
// one column, else (no primary key) orderingColumn, as before. The ordering
// column is checked only when a snapshot will run: change capture does not
// page by it.
func (c *Combined) checkKeys(ctx context.Context, snapshotRuns bool) (string, error) {
	target := strings.Join([]string{c.keyspace, c.tabletType}, "@")
	session := c.conn.Session(target, &query.ExecuteOptions{IncludedFields: query.ExecuteOptions_ALL})

	// Invariant 6: a table whose key uniqueness cannot be read is refused,
	// never assumed unique.
	// guard: key-uniqueness-unknown-fails-closed tests=^TestSource_KeyUniquenessUnknownFailsClosed$
	table, err := keycheck.Load(ctx, sessionQuery(session), c.keyspace, c.table)
	if err != nil {
		return "", &CodedError{
			Code: CodeKeyUniquenessUnknown,
			Path: pathTable,
			Message: fmt.Sprintf("cannot tell whether the key and ordering columns of table %s in keyspace %s are unique",
				c.table, c.keyspace),
			Fix: "check that the table exists in the keyspace and that the vtgate user can read information_schema and " +
				"run SHOW VSCHEMA VINDEXES and SHOW VITESS_SHARDS; " + keycheck.Fix,
			Err: err,
		}
	}

	keyColumn := c.keyColumn
	switch {
	case keyColumn != "":
	case len(table.PrimaryKey) == 1:
		keyColumn = table.PrimaryKey[0]
	case len(table.PrimaryKey) == 0:
		keyColumn = c.orderingColumn
	}

	if len(table.PrimaryKey) > 1 {
		// Invariant 6: a composite primary key is keyed by all its columns
		// or refused; keyed by one, rows sharing that value are merged, a
		// delete of one removes the others, and a key change looks like an
		// update of the same row.
		// guard: composite-primary-key-refused tests=^TestSource_CompositePrimaryKeyFailsClosed$
		if ok, why := table.Unique(keyColumn); keyColumn == "" || !ok {
			if keyColumn == "" {
				why = "keyColumn is not set"
			}

			return "", &CodedError{
				Code: CodeCompositePrimaryKey,
				Path: pathKeyColumn,
				Message: fmt.Sprintf("table %s has a primary key of %d columns (%s), and the source keys records "+
					"by one column; %s, so rows would be merged or deleted together at the destination",
					c.table, len(table.PrimaryKey), strings.Join(table.PrimaryKey, ", "), why),
				Fix: "set keyColumn to a column that is unique on its own, or " + keycheck.Fix,
			}
		}
	}

	// Invariant 6: records are keyed by a column that identifies one row.
	// guard: key-column-not-unique-refused tests=^TestSource_KeyColumnNotUniqueFailsClosed$
	if ok, why := table.Unique(keyColumn); !ok {
		return "", &CodedError{
			Code: CodeKeyColumnNotUnique,
			Path: pathKeyColumn,
			Message: fmt.Sprintf("the source keys records of table %s by column %q, which does not identify one row: "+
				"%s; rows sharing a value would be merged or deleted together at the destination", c.table, keyColumn, why),
			Fix: keycheck.Fix,
		}
	}

	// Invariant 3: keyset paging by a column that repeats skips the rows
	// that share a value across a page boundary (#198).
	// guard: ordering-column-not-unique-refused tests=^(TestSource_OrderingColumnNotUniqueFailsClosed|TestSource_Snapshot_NonUniqueOrderingColumnPaging)$
	if snapshotRuns {
		if ok, why := table.Unique(c.orderingColumn); !ok {
			return "", &CodedError{
				Code: CodeOrderingColumnNotUnique,
				Path: pathOrderingColumn,
				Message: fmt.Sprintf("the snapshot of table %s pages by column %q, which does not identify one row: %s; "+
					"rows that share a value across a page boundary would be skipped", c.table, c.orderingColumn, why),
				Fix: keycheck.Fix,
			}
		}
	}

	return keyColumn, nil
}

// recheckKeys returns a function that runs checkKeys again while the
// iterator runs, for the column the source resolved at Open; the ordering
// column too when paging (snapshot). It returns the same coded errors.
func (c *Combined) recheckKeys(paging bool) func(context.Context) error {
	return func(ctx context.Context) error {
		_, err := c.checkKeys(ctx, paging)

		return err
	}
}

// sessionQuery runs statements on a vtgate session for keycheck.
func sessionQuery(session *vtgateconn.VTGateSession) keycheck.Query {
	return func(ctx context.Context, stmt string) ([][]string, error) {
		res, err := session.Execute(ctx, stmt, nil)
		if err != nil {
			return nil, err //nolint:wrapcheck // keycheck wraps it with what it was reading
		}
		rows := make([][]string, len(res.Rows))
		for i, r := range res.Rows {
			rows[i] = make([]string, len(r))
			for j, v := range r {
				rows[i][j] = v.ToString()
			}
		}

		return rows, nil
	}
}

// registerCustomVitessDialer registers a custom dialer. If the username and password arguments are provided,
// GRPC authentication will be enabled.
func registerCustomVitessDialer(maxRetries int, retryTimeout time.Duration, username, password string) {
	grpcDialOptions := []grpc.DialOption{
		grpc.WithContextDialer(func(ctx context.Context, address string) (net.Conn, error) {
			return retrydialer.DialWithRetries(ctx, maxRetries, retryTimeout, address)
		}),
	}

	if username != "" && password != "" {
		grpcDialOptions = append(grpcDialOptions,
			grpc.WithPerRPCCredentials(
				&grpcclient.StaticAuthClientCreds{
					Username: username,
					Password: password,
				},
			),
		)
	}

	vtgateconn.RegisterDialer(vitessProtocolName, grpcvtgateconn.Dial(grpcDialOptions...))
}
