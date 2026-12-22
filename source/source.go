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

package source

import (
	"context"
	"errors"
	"fmt"

	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"

	"github.com/conduitio-labs/conduit-connector-vitess/source/iterator"
)

//go:generate mockgen -package mock -source ./source.go -destination ./mock/source.go

// Iterator defines an Iterator interface needed for the Source.
type Iterator interface {
	HasNext(ctx context.Context) (bool, error)
	Next(ctx context.Context) (opencdc.Record, error)
	Stop(ctx context.Context) error
}

// Source is a Vitess source plugin.
type Source struct {
	sdk.UnimplementedSource

	iterator Iterator
	// wrapIterator, when set, wraps the iterator Open creates; tests use it to
	// observe the iterator without racing the SDK's read-ahead.
	wrapIterator func(Iterator) Iterator
	config       Config
	// created is set by LifecycleOnCreated: Conduit is starting this
	// connector for the first time, so an Open without a position is a real
	// first start and not a restart before the first ack.
	created bool
}

// NewSource creates new instance of the Source.
func NewSource() sdk.Source {
	return sdk.SourceWithMiddleware(&Source{})
}

// Config returns the Source configuration, which the SDK parses and validates.
func (s *Source) Config() sdk.SourceConfig {
	return &s.config
}

// LifecycleOnCreated records that Conduit is starting this connector for the
// first time. Conduit calls it after Configure and before Open, once in the
// lifetime of a connector, on the same plugin instance as that Open; a restart
// does not call it again.
func (s *Source) LifecycleOnCreated(context.Context, config.Config) error {
	s.created = true

	return nil
}

// Open makes sure everything is prepared to read records.
//
// An Open without a position that is not the connector's first start is
// refused with [iterator.CodeStartPositionLost]. Conduit saves a source
// position only when a record is acked, so a restart before the first ack
// opens with no position. If an earlier run captured a start point (the GTID
// set of its Open, or the snapshot taken from it), that point is lost, and
// starting again from the present would skip every change since then with
// snapshot off, and every delete since then with snapshot on (#186). The
// source cannot tell that case from a failed first start or a restart before
// any change, so it refuses all three (see startPositionLostError). The two
// false refusals stay until the source has a durable start point that
// survives a restart before the first ack (#195); ConduitIO/conduit#3813 is a
// different gap (a crash window in which OnCreated fires twice) and does not
// remove them.
func (s *Source) Open(ctx context.Context, sdkPosition opencdc.Position) (err error) {
	// Invariant 3: a restart before the first ack never starts from the
	// present. Fail closed; the operator resets deliberately.
	// guard: start-position-lost-fails-closed tests=^(TestSource_Open_RestartWithoutPositionFailsClosed|TestSource_RestartBeforeFirstAckFailsClosed|TestSource_Open_FailedFirstStartIsRefusedWithAnAccurateMessage)$
	if len(sdkPosition) == 0 && !s.created {
		return startPositionLostError(s.config.Snapshot)
	}

	var position *iterator.Position
	if len(sdkPosition) > 0 {
		position, err = iterator.ParsePosition(sdkPosition)
		if err != nil {
			return fmt.Errorf("parse position: %w", err)
		}
	}

	s.iterator, err = iterator.NewCombined(ctx, iterator.CombinedParams{
		Address:                s.config.Address,
		Table:                  s.config.Table,
		KeyColumn:              s.config.KeyColumn,
		Keyspace:               s.config.Keyspace,
		TabletType:             s.config.TabletType,
		OrderingColumn:         s.config.OrderingColumn,
		Columns:                s.config.Columns,
		BatchSize:              s.config.BatchSize,
		MaxRetries:             s.config.MaxRetries,
		RetryTimeout:           s.config.RetryTimeout,
		Snapshot:               s.config.Snapshot,
		AllowReplicaLossWindow: s.config.SnapshotAllowReplicaLossWindow,
		Username:               s.config.Username,
		Password:               s.config.Password,
		Position:               position,
	})
	if err != nil {
		return fmt.Errorf("init combined iterator: %w", err)
	}

	if s.wrapIterator != nil {
		s.iterator = s.wrapIterator(s.iterator)
	}

	return nil
}

// startPositionLostError is the refusal of an Open without a position that is
// not the connector's first start.
//
// The message does not claim that an earlier run read anything: Conduit marks
// a connector as started (and stops calling LifecycleOnCreated) before the
// plugin's first Open, and keeps the mark when that Open fails. So a first
// start that failed (bad configuration, vtgate down) and a restart of a source
// whose table had no change yet are refused too. The connector cannot tell
// them from a restart that lost its start point, so it fails closed in every
// case.
func startPositionLostError(snapshot bool) error {
	unsafe := "starting from the present now would skip every insert, update and delete made since then"
	reset := "a source with snapshot off starts from the present, so changes made before the reset are not delivered"
	if snapshot {
		unsafe = "snapshotting again now would recover inserts and updates but not deletes made since then"
		reset = "a source with snapshot on (the default) re-reads the table, which recovers inserts and updates but not " +
			"rows deleted upstream in the meantime"
	}

	return &iterator.CodedError{
		Code: iterator.CodeStartPositionLost,
		Path: ConfigSnapshot,
		Message: "the source has no saved position and this is not the connector's first start, so the changes made " +
			"since its first start cannot be proven delivered; " + unsafe + ". " +
			"This also happens when the first start failed (for example on a bad configuration or an unreachable vtgate) " +
			"or when no record was acknowledged before the restart (a table with no changes yet); " +
			"editing the configuration does not clear it",
		Fix: "reset the source deliberately: with the pipeline stopped, delete the source connector and create it " +
			"again (API: DELETE /v1/connectors/{id}, then POST /v1/connectors with the same type, plugin, pipeline " +
			"and settings; in a pipeline config file: give the source connector a new id and apply the file, no " +
			"--allow-position-reset needed since there is no stored position), then start the pipeline. Conduit has " +
			"no operation that clears only the position. After the recreate " + reset + ". " +
			"See \"Restart before the first acknowledgement\" in the README and #195",
	}
}

// Read fetches a record from an iterator.
// If there's no record will return sdk.ErrBackoffRetry.
func (s *Source) Read(ctx context.Context) (opencdc.Record, error) {
	hasNext, err := s.iterator.HasNext(ctx)
	if err != nil {
		return opencdc.Record{}, readError(ctx, fmt.Errorf("has next: %w", err))
	}

	if !hasNext {
		return opencdc.Record{}, sdk.ErrBackoffRetry
	}

	record, err := s.iterator.Next(ctx)
	if err != nil {
		return opencdc.Record{}, readError(ctx, fmt.Errorf("get next record: %w", err))
	}

	return record, nil
}

// readError marks a failure of a Read whose context was cancelled as such. The
// SDK treats only context.Canceled as a clean stop of a source, and in
// passthrough mode (sdk.batch.size 0) it cancels the Read context at Stop. A gRPC
// call interrupted by that cancellation fails with a status error that does not
// unwrap to context.Canceled, and would be reported as a failure of the source
// (#178). The original error stays in the chain.
//
// Only a context that this source's stop cancelled (ctx.Err() is
// context.Canceled) makes a clean stop. A context that ended for another
// reason (a deadline) keeps its own error, so a stall is not clean, and the
// result must not unwrap to context.Canceled even when err does: the SDK would
// take it for a clean stop and report nothing (#182). Such an err is kept as
// text, not wrapped.
//
// The SDK returns nil for a Canceled Read without logging, so a real fault that
// coincides with a stop would vanish. Unless the error is part of the stop
// itself (see isPartOfStop), it is logged at Warn here. No record
// is lost either way: the failed Read delivered none, and the fault comes back
// on the next run if it persists.
func readError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		// guard: stop-warn-only-for-a-fault tests=^TestReadError_LogsAFaultThatCoincidesWithAStop$
		if !isPartOfStop(ctxErr, err) {
			msg := "read failed while the source was stopping; treated as a stop"
			if !errors.Is(ctxErr, context.Canceled) {
				msg = "read failed after its context ended without a stop; reported as a failure"
			}
			sdk.Logger(ctx).Warn().Err(err).Msg(msg)
		}

		// Invariant 3: a Read that ended by deadline is a failure, never a
		// clean stop, whatever the error it failed with unwraps to.
		// guard: deadline-read-is-not-a-clean-stop tests=^TestReadError_DeadlineIsNeverACleanStop$
		if !errors.Is(ctxErr, context.Canceled) && errors.Is(err, context.Canceled) {
			return fmt.Errorf("%w: %s", ctxErr, err.Error())
		}

		// guard: stop-read-error-is-context-canceled tests=^TestSource_Stop_PassthroughModeDuringSnapshotEndsCleanly$
		return errors.Join(err, ctxErr)
	}

	return err
}

// isPartOfStop reports whether err is the expected result of the stop that
// ended the Read context (ctxErr), so that it needs no Warn: the iterator's own
// stop signal, a context cancellation, or the gRPC Canceled status of a call
// that our own cancellation interrupted (the snapshot's StreamExecute).
//
// Nothing is part of a stop unless ctxErr is context.Canceled, that is, unless
// this source cancelled the Read context itself. On a context that ended any
// other way (a deadline) there was no stop: a stop signal, a cancellation or a
// gRPC Canceled there (which could be a server-side cancel) must be logged
// (#182). On a live context readError is not reached at all, so a server-side
// cancel there is returned as the real error it is.
func isPartOfStop(ctxErr, err error) bool {
	// guard: grpc-canceled-quiet-only-on-own-stop tests=^(TestReadError_LogsAFaultThatCoincidesWithAStop|TestReadError_DeadlineIsNeverACleanStop)$
	if !errors.Is(ctxErr, context.Canceled) {
		return false
	}

	// guard: stop-signal-is-not-warned tests=^TestReadError_LogsAFaultThatCoincidesWithAStop$
	if errors.Is(err, iterator.ErrStopped) || errors.Is(err, context.Canceled) {
		return true
	}

	return isGRPCCanceled(err)
}

// isGRPCCanceled reports whether err carries a Canceled status, either a plain
// gRPC status or the vtgate error vitess builds from one (the snapshot's
// StreamExecute fails with the latter: "Code: CANCELED / rpc error: code =
// Canceled desc = context canceled"). status.FromError does not see through the
// vitess error, and vterrors.Code does not see through fmt's %w wrapping, so
// both are checked, the second with errors.As.
func isGRPCCanceled(err error) bool {
	if st, ok := status.FromError(err); ok && st.Code() == codes.Canceled {
		return true
	}

	var coded vterrors.ErrorWithCode

	return errors.As(err, &coded) && coded.ErrorCode() == vtrpcpb.Code_CANCELED
}

// Ack does nothing. We don't need acks for the Snapshot or CDC iterators.
// It just returns nil here in order to pass the acceptance tests properly.
func (s *Source) Ack(ctx context.Context, position opencdc.Position) error {
	sdk.Logger(ctx).Debug().Str("position", string(position)).Msg("got ack")

	return nil
}

// Teardown closes connections, stops iterator.
func (s *Source) Teardown(ctx context.Context) error {
	if s.iterator != nil {
		return s.iterator.Stop(ctx)
	}

	return nil
}
