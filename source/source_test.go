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
func TestReadError_LogsAFaultThatCoincidesWithAStop(t *testing.T) {
	t.Parallel()

	fault := errors.New("rpc error: code = Unavailable desc = connection reset")

	tests := []struct {
		name       string
		ctx        func() (context.Context, context.CancelFunc)
		err        error
		wantCancel bool
		wantLog    bool
	}{
		{
			name: "fault on a cancelled context is logged and marked clean",
			ctx: func() (context.Context, context.CancelFunc) {
				c, cancel := context.WithCancel(context.Background())
				cancel()

				return c, func() {}
			},
			err: fmt.Errorf("get next record: %w", fault), wantCancel: true, wantLog: true,
		},
		{
			name: "the iterator stop signal is not logged",
			ctx: func() (context.Context, context.CancelFunc) {
				c, cancel := context.WithCancel(context.Background())
				cancel()

				return c, func() {}
			},
			err:        fmt.Errorf("has next: %w", errors.Join(iterator.ErrStopped, context.Canceled)),
			wantCancel: true,
		},
		{
			name: "a live context is untouched and not logged",
			ctx: func() (context.Context, context.CancelFunc) {
				return context.WithCancel(context.Background())
			},
			err: fault,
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
			is.Equal(errors.Is(got, context.Canceled), tc.wantCancel)
			is.Equal(strings.Contains(buf.String(), "connection reset"), tc.wantLog)
		})
	}
}
