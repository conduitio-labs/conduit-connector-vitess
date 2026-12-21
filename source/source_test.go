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
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-vitess/source/iterator"
	"github.com/conduitio-labs/conduit-connector-vitess/source/mock"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
	"github.com/rs/zerolog"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"vitess.io/vitess/go/vt/vterrors"
)

func TestSource_Configure(t *testing.T) {
	t.Parallel()

	type args struct {
		cfg map[string]string
	}

	tests := []struct {
		name    string
		args    args
		wantErr bool
	}{
		{
			name: "success",
			args: args{
				cfg: map[string]string{
					ConfigAddress:        "localhost:15991",
					ConfigTable:          "users",
					ConfigUsername:       "admin",
					ConfigPassword:       "super_secret",
					ConfigKeyspace:       "test",
					ConfigTabletType:     "primary",
					ConfigOrderingColumn: "id",
					ConfigKeyColumn:      "id",
				},
			},
			wantErr: false,
		},
		{
			name: "fail, missing orderingColumn",
			args: args{
				cfg: map[string]string{
					ConfigAddress:    "localhost:15991",
					ConfigTable:      "users",
					ConfigUsername:   "admin",
					ConfigPassword:   "super_secret",
					ConfigKeyspace:   "test",
					ConfigTabletType: "primary",
				},
			},
			wantErr: true,
		},
		{
			name: "fail, invalid orderingColumn, max",
			args: args{
				cfg: map[string]string{
					ConfigAddress:    "localhost:15991",
					ConfigTable:      "users",
					ConfigUsername:   "admin",
					ConfigPassword:   "super_secret",
					ConfigKeyspace:   "test",
					ConfigTabletType: "primary",
					ConfigOrderingColumn: "veeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee" +
						"eeeeeeeeeeeeeeeeeeeeeeerylongcolumnname",
					ConfigKeyColumn: "id",
				},
			},
			wantErr: true,
		},
		{
			name: "fail, invalid columns, max",
			args: args{
				cfg: map[string]string{
					ConfigAddress:        "localhost:15991",
					ConfigTable:          "users",
					ConfigUsername:       "admin",
					ConfigPassword:       "super_secret",
					ConfigKeyspace:       "test",
					ConfigTabletType:     "primary",
					ConfigOrderingColumn: "id",
					ConfigKeyColumn:      "id",
					ConfigColumns: "id,veeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee" +
						"eeeeeeeeeeeeeeeeeeeeeeerylongcolumnname",
				},
			},
			wantErr: true,
		},
		{
			name: "fail, invalid batchSize, gte",
			args: args{
				cfg: map[string]string{
					ConfigAddress:        "localhost:15991",
					ConfigTable:          "users",
					ConfigUsername:       "admin",
					ConfigPassword:       "super_secret",
					ConfigKeyspace:       "test",
					ConfigTabletType:     "primary",
					ConfigOrderingColumn: "id",
					ConfigKeyColumn:      "id",
					ConfigBatchSize:      "0",
				},
			},
			wantErr: true,
		},
		{
			name: "fail, invalid batchSize, lte",
			args: args{
				cfg: map[string]string{
					ConfigAddress:        "localhost:15991",
					ConfigTable:          "users",
					ConfigUsername:       "admin",
					ConfigPassword:       "super_secret",
					ConfigKeyspace:       "test",
					ConfigTabletType:     "primary",
					ConfigOrderingColumn: "id",
					ConfigKeyColumn:      "id",
					ConfigBatchSize:      "1000000",
				},
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			d := &Source{}
			if err := configureSource(context.Background(), d, tt.args.cfg); (err != nil) != tt.wantErr {
				t.Errorf("Source.Configure() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestSource_ReadSuccess(t *testing.T) {
	t.Parallel()

	is := is.New(t)

	ctrl := gomock.NewController(t)
	ctx := context.Background()

	st := make(opencdc.StructuredData)
	st["key"] = "value"

	metadata := make(opencdc.Metadata)
	metadata.SetCreatedAt(time.Time{})

	record := opencdc.Record{
		Position: opencdc.Position(`{"last_processed_element_value": 1}`),
		Metadata: metadata,
		Key:      st,
		Payload: opencdc.Change{
			After: st,
		},
	}

	it := mock.NewMockIterator(ctrl)
	it.EXPECT().HasNext(ctx).Return(true, nil)
	it.EXPECT().Next(ctx).Return(record, nil)

	s := Source{
		iterator: it,
	}

	r, err := s.Read(ctx)
	is.NoErr(err)

	is.Equal(r, record)
}

func TestSource_ReadFailHasNext(t *testing.T) {
	t.Parallel()

	is := is.New(t)

	ctrl := gomock.NewController(t)
	ctx := context.Background()

	it := mock.NewMockIterator(ctrl)
	it.EXPECT().HasNext(ctx).Return(true, errors.New("get data: fail"))

	s := Source{
		iterator: it,
	}

	_, err := s.Read(ctx)
	is.Equal(err != nil, true)
}

func TestSource_ReadFailNext(t *testing.T) {
	t.Parallel()

	is := is.New(t)

	ctrl := gomock.NewController(t)
	ctx := context.Background()

	it := mock.NewMockIterator(ctrl)
	it.EXPECT().HasNext(ctx).Return(true, nil)
	it.EXPECT().Next(ctx).Return(opencdc.Record{}, errors.New("key is not exist"))

	s := Source{
		iterator: it,
	}

	_, err := s.Read(ctx)
	is.Equal(err != nil, true)
}

func TestSource_TeardownSuccess(t *testing.T) {
	t.Parallel()

	is := is.New(t)

	ctrl := gomock.NewController(t)
	ctx := context.Background()

	it := mock.NewMockIterator(ctrl)
	it.EXPECT().Stop(ctx).Return(nil)

	s := Source{
		iterator: it,
	}

	err := s.Teardown(ctx)
	is.NoErr(err)
}

func TestSource_TeardownFail(t *testing.T) {
	t.Parallel()

	is := is.New(t)

	ctrl := gomock.NewController(t)
	ctx := context.Background()

	it := mock.NewMockIterator(ctrl)
	it.EXPECT().Stop(ctx).Return(errors.New("some error"))

	s := Source{
		iterator: it,
	}

	err := s.Teardown(ctx)
	is.Equal(err != nil, true)
}

// A fault that coincides with a stop is turned into a clean stop for the SDK,
// which does not log a Canceled Read. readError must log it, or it vanishes.
// What is part of the stop itself (the iterator's stop signal, a cancellation,
// a gRPC Canceled caused by our own cancel) must not add a Warn per stop.
func TestReadError_LogsAFaultThatCoincidesWithAStop(t *testing.T) {
	t.Parallel()

	fault := errors.New("rpc error: code = Unavailable desc = connection reset")
	grpcCanceled := status.Error(codes.Canceled, "context canceled")
	grpcUnavailable := status.Error(codes.Unavailable, "connection reset")
	// What the snapshot's StreamExecute returns when the Read context is
	// cancelled: the vitess error built from the gRPC status (checked against
	// vttestserver v21.0.1, see the integration test).
	vtCanceled := vterrors.FromGRPC(grpcCanceled)

	cancelled := func() (context.Context, context.CancelFunc) {
		c, cancel := context.WithCancel(context.Background())
		cancel()

		return c, func() {}
	}
	deadlineExceeded := func() (context.Context, context.CancelFunc) {
		return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	}
	live := func() (context.Context, context.CancelFunc) {
		return context.WithCancel(context.Background())
	}

	tests := []struct {
		name         string
		ctx          func() (context.Context, context.CancelFunc)
		err          error
		wantCanceled bool // the result unwraps to context.Canceled
		wantWarns    int
	}{
		{
			name: "fault on a cancelled context is logged and marked clean",
			ctx:  cancelled,
			err:  fmt.Errorf("get next record: %w", fault), wantCanceled: true, wantWarns: 1,
		},
		{
			name:         "the iterator stop signal is not logged",
			ctx:          cancelled,
			err:          fmt.Errorf("has next: %w", errors.Join(iterator.ErrStopped, context.Canceled)),
			wantCanceled: true,
		},
		{
			name:         "the bare iterator stop signal is not logged",
			ctx:          cancelled,
			err:          fmt.Errorf("has next: %w", iterator.ErrStopped),
			wantCanceled: true,
		},
		{
			name:         "a context cancellation is not logged",
			ctx:          cancelled,
			err:          fmt.Errorf("get next record: %w", context.Canceled),
			wantCanceled: true,
		},
		{
			name:         "gRPC Canceled after our own cancel is part of the stop and not logged",
			ctx:          cancelled,
			err:          fmt.Errorf("get next record: %w", grpcCanceled),
			wantCanceled: true,
		},
		{
			name:         "the vtgate Canceled error after our own cancel is part of the stop and not logged",
			ctx:          cancelled,
			err:          fmt.Errorf("has next: %w", fmt.Errorf("stream execute select query: %w", vtCanceled)),
			wantCanceled: true,
		},
		{
			name: "the vtgate Canceled error after a deadline is logged",
			ctx:  deadlineExceeded,
			err:  fmt.Errorf("has next: %w", vtCanceled), wantWarns: 1,
		},
		{
			name: "the vtgate Canceled error on a live context is returned as the real error",
			ctx:  live,
			err:  fmt.Errorf("has next: %w", vtCanceled),
		},
		{
			name: "another vtgate error after our own cancel is logged",
			ctx:  cancelled,
			err:  fmt.Errorf("has next: %w", vterrors.FromGRPC(grpcUnavailable)), wantCanceled: true, wantWarns: 1,
		},
		{
			name: "gRPC Canceled after a deadline is logged, it may be a server-side cancel",
			ctx:  deadlineExceeded,
			err:  fmt.Errorf("get next record: %w", grpcCanceled), wantWarns: 1,
		},
		{
			name: "another gRPC status after our own cancel is logged",
			ctx:  cancelled,
			err:  fmt.Errorf("get next record: %w", grpcUnavailable), wantCanceled: true, wantWarns: 1,
		},
		{
			name: "a live context is untouched and not logged by readError",
			ctx:  live,
			err:  fault,
		},
		{
			name: "gRPC Canceled on a live context is returned as the real error",
			ctx:  live,
			err:  fmt.Errorf("get next record: %w", grpcCanceled),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			is := is.New(t)

			var buf bytes.Buffer
			ctx, cancel := tc.ctx()
			defer cancel()
			ctx = zerolog.New(&buf).WithContext(ctx)

			got := readError(ctx, tc.err)

			is.True(errors.Is(got, tc.err))
			is.Equal(errors.Is(got, context.Canceled), tc.wantCanceled)
			// Anything logged at all counts: a skip condition that stops
			// applying adds a Warn per stop, and no other line is expected.
			is.Equal(strings.Count(buf.String(), `"level":"warn"`), tc.wantWarns)
			is.Equal(strings.Count(buf.String(), "\n"), tc.wantWarns)
		})
	}
}

// Invariant 3 (#182): a Read whose context ended by deadline was not stopped,
// so it is a failure, logged and returned, even when the error it failed with
// unwraps to context.Canceled. The SDK treats any error that unwraps to
// context.Canceled as a clean stop and reports nothing.
//
// guard: deadline-read-is-not-a-clean-stop tests=^TestReadError_DeadlineIsNeverACleanStop$
func TestReadError_DeadlineIsNeverACleanStop(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
		// chained: the result still wraps err (it does not unwrap to
		// context.Canceled, so it can stay in the chain).
		chained bool
	}{
		{
			name: "a context cancellation after a deadline",
			err:  fmt.Errorf("get next record: %w", context.Canceled),
		},
		{
			name: "the iterator stop signal joined with a cancellation after a deadline",
			err:  fmt.Errorf("has next: %w", errors.Join(iterator.ErrStopped, context.Canceled)),
		},
		{
			name:    "the iterator stop signal after a deadline",
			err:     fmt.Errorf("has next: %w", iterator.ErrStopped),
			chained: true,
		},
		{
			name:    "a coded error after a deadline keeps its code",
			err:     fmt.Errorf("has next: %w", &iterator.CodedError{Code: iterator.CodeGTIDUnavailable, Message: "m", Fix: "f"}),
			chained: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			is := is.New(t)

			var buf bytes.Buffer
			ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			defer cancel()
			ctx = zerolog.New(&buf).WithContext(ctx)

			got := readError(ctx, tc.err)

			is.True(!errors.Is(got, context.Canceled)) // not a clean stop for the SDK
			is.True(errors.Is(got, context.DeadlineExceeded))
			is.True(strings.Contains(got.Error(), tc.err.Error())) // the cause is not lost
			is.Equal(errors.Is(got, tc.err), tc.chained)
			if tc.chained {
				is.Equal(iterator.CodeOf(got), iterator.CodeOf(tc.err))
			}
			is.Equal(strings.Count(buf.String(), `"level":"warn"`), 1)
			is.Equal(strings.Count(buf.String(), "\n"), 1)
		})
	}
}
