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

package source

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-vitess/source/iterator"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
)

// Invariant 3 (#186): an Open without a position that is not the connector's
// first start (no LifecycleOnCreated before it) is a restart before the first
// ack, and is refused before anything is dialled, with snapshot on and off.
// Through the SDK middleware too, which is how Conduit calls the source.
//
// guard: start-position-lost-fails-closed tests=^(TestSource_Open_RestartWithoutPositionFailsClosed|TestSource_RestartBeforeFirstAckFailsClosed)$
func TestSource_Open_RestartWithoutPositionFailsClosed(t *testing.T) {
	t.Parallel()

	for _, snapshot := range []bool{false, true} {
		for name, pos := range map[string]opencdc.Position{"nil": nil, "empty": {}} {
			t.Run(fmt.Sprintf("snapshot=%v position=%s", snapshot, name), func(t *testing.T) {
				t.Parallel()
				is := is.New(t)

				// Nothing listens on the address: if Open got past the check,
				// it would fail on the dial with another error.
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				s := new(Source)
				is.NoErr(configureSource(ctx, s, map[string]string{
					ConfigAddress: "localhost:1", ConfigTable: "t", ConfigKeyspace: "test", ConfigOrderingColumn: "id",
					ConfigSnapshot: fmt.Sprint(snapshot),
				}))
				err := s.Open(ctx, pos)

				is.Equal(iterator.CodeOf(err), iterator.CodeStartPositionLost)
				is.True(s.iterator == nil)
			})
		}
	}

	t.Run("through the SDK middleware", func(t *testing.T) {
		t.Parallel()
		is := is.New(t)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		src := NewSource()
		is.NoErr(configureSource(ctx, src, map[string]string{
			ConfigAddress: "localhost:1", ConfigTable: "t", ConfigKeyspace: "test", ConfigOrderingColumn: "id",
		}))

		is.Equal(iterator.CodeOf(src.Open(ctx, nil)), iterator.CodeStartPositionLost)
	})

	t.Run("a saved position is not refused", func(t *testing.T) {
		t.Parallel()
		is := is.New(t)

		s := &Source{}
		err := s.Open(context.Background(), opencdc.Position("not json"))

		is.True(err != nil)
		is.True(iterator.CodeOf(err) != iterator.CodeStartPositionLost) // the parse error, not the refusal
	})
}

// Invariant 3 (#186), against vttestserver: the reproduction from the issue. A
// change-capture-only source that is restarted before its first ack must not
// start again from the present: rows 301 (written while the first run was
// reading) and 302 (written while it was down) would never be delivered. The
// restart is refused with vitess.source.start_position_lost. With the snapshot
// on, the restart is refused too (a second snapshot would not deliver deletes).
//
// guard: start-position-lost-fails-closed tests=^(TestSource_Open_RestartWithoutPositionFailsClosed|TestSource_RestartBeforeFirstAckFailsClosed)$
func TestSource_RestartBeforeFirstAckFailsClosed(t *testing.T) { //nolint:paralleltest // concurrent vtgate dials race inside vitess (grpcvtgateconn.Dial)
	for _, snapshot := range []string{"false", "true"} { //nolint:paralleltest // see above
		t.Run("snapshot="+snapshot, func(t *testing.T) {
			is := is.New(t)
			ctx := context.Background()
			table := "conduit_restart_before_first_ack_" + snapshot

			cfg := prepareConfig(t, table)
			cfg[ConfigSnapshot] = snapshot
			prepareGTIDTable(ctx, t, cfg, table)
			execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (int_column, text_column) values (300, 'existing')", table))

			// First start: Conduit calls LifecycleOnCreated, then Open(nil).
			s1 := new(Source)
			is.NoErr(configureSource(ctx, s1, cfg))
			is.NoErr(openFirstRun(ctx, s1))

			execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (int_column, text_column) values (301, 'before-restart')", table))

			readCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
			defer cancel()
			_, err := readWithRetry(readCtx, t, s1, 500*time.Millisecond) // read, never acked
			is.NoErr(err)
			is.NoErr(s1.Teardown(ctx)) // the restart

			execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (int_column, text_column) values (302, 'downtime')", table))
			execSQL(ctx, t, cfg, fmt.Sprintf("delete from %s where int_column = 300", table))

			// Restart: no ack, so Conduit has no position, and it does not
			// call LifecycleOnCreated again.
			s2 := new(Source)
			is.NoErr(configureSource(ctx, s2, cfg))
			err = s2.Open(ctx, nil)
			t.Cleanup(func() { _ = s2.Teardown(ctx) })

			if err == nil {
				execSQL(ctx, t, cfg, fmt.Sprintf("insert into %s (int_column, text_column) values (303, 'after-restart')", table))
				collectCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
				defer cancel()
				got, missing := collect(collectCtx, t, s2,
					seen{op: opencdc.OperationCreate, id: 301, text: "before-restart"},
					seen{op: opencdc.OperationCreate, id: 302, text: "downtime"},
					seen{op: opencdc.OperationDelete, id: 300},
					seen{op: opencdc.OperationCreate, id: 303, text: "after-restart"},
				)
				t.Fatalf("the restart without a position was not refused; DELIVERED %+v, MISSING %+v", got, missing)
			}

			is.Equal(iterator.CodeOf(err), iterator.CodeStartPositionLost)
		})
	}
}
