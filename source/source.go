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

	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"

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
}

// NewSource creates new instance of the Source.
func NewSource() sdk.Source {
	return sdk.SourceWithMiddleware(&Source{})
}

// Config returns the Source configuration, which the SDK parses and validates.
func (s *Source) Config() sdk.SourceConfig {
	return &s.config
}

// Open makes sure everything is prepared to read records.
func (s *Source) Open(ctx context.Context, sdkPosition opencdc.Position) (err error) {
	var position *iterator.Position
	if sdkPosition != nil {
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
// (#178). The original error stays in the chain. A context that ended for
// another reason (a deadline) keeps its own error, so a stall is not clean.
//
// The SDK returns nil for a Canceled Read without logging, so a real fault that
// coincides with a stop would vanish. Unless the error is the iterator's own
// stop signal or already is a cancellation, it is logged at Warn here. No record
// is lost either way: the failed Read delivered none, and the fault comes back
// on the next run if it persists.
func readError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		if !errors.Is(err, iterator.ErrStopped) && !errors.Is(err, context.Canceled) {
			sdk.Logger(ctx).Warn().Err(err).
				Msg("read failed while the source was stopping; treated as a stop")
		}

		// guard: stop-read-error-is-context-canceled tests=^TestSource_Stop_PassthroughModeDuringSnapshotEndsCleanly$
		return errors.Join(err, ctxErr)
	}

	return err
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
