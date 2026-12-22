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

package iterator

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
	"go.uber.org/goleak"
	"vitess.io/vitess/go/vt/proto/binlogdata"
)

// ctxReader is a VStream reader bound to a context, like a real stream: Recv
// returns the next transaction until the context is cancelled, then its error.
// With block set it returns nothing and waits for the cancellation instead.
type ctxReader struct {
	ctx   context.Context //nolint:containedctx // models a stream's lifetime
	block bool
	// inRecv is closed once Recv is blocked waiting for the context.
	inRecv *sync.Once
	ready  chan struct{}
}

func (r ctxReader) Recv() ([]*binlogdata.VEvent, error) {
	if r.block {
		r.inRecv.Do(func() { close(r.ready) })
		<-r.ctx.Done()

		return nil, r.ctx.Err()
	}
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}

	return []*binlogdata.VEvent{fieldEvent(), rowEventOf("1"), vgtidEvent("MySQL56/u:1-2")}, nil
}

func newTeardownCDC(ctx context.Context, block bool) *cdc {
	streamCtx, cancel := context.WithCancel(ctx)

	return &cdc{
		reader:   ctxReader{ctx: streamCtx, block: block, inRecv: &sync.Once{}, ready: make(chan struct{})},
		records:  make(chan opencdc.Record, 1), // fills at once, nobody reads
		errCh:    make(chan error, 1),
		stopCh:   make(chan struct{}, 1),
		position: &Position{Mode: ModeCDC, Keyspace: "test", ShardGtids: testStartGtids()},
		done:     streamCtx.Done(),
		cancel:   cancel,
		ctxErr:   streamCtx.Err,
		exited:   make(chan struct{}),
		table:    "users", keyColumn: "int_column", orderingColumn: "int_column",
	}
}

// Invariant 7: shutdown leaks nothing. The SDK cancels the context given to
// Open at Teardown. The listener must end when that happens, both while it waits
// in Recv and while it is blocked sending into a full records channel that
// nobody reads any more; before, the second case kept the goroutine for ever.
//
// guard: cdc-listener-ends-on-context-cancel tests=^TestCDC_ListenerEndsWhenTheOpenContextIsCancelled$
func TestCDC_ListenerEndsWhenTheOpenContextIsCancelled(t *testing.T) { //nolint:paralleltest // goleak inspects the whole process
	for name, block := range map[string]bool{ //nolint:paralleltest // goleak inspects the whole process
		"waiting in Recv":                     true,
		"blocked sending into a full channel": false,
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

			ctx, cancel := context.WithCancel(context.Background())
			c := newTeardownCDC(ctx, block)

			ended := make(chan struct{})
			go func() {
				defer close(ended)
				c.listen(ctx)
			}()

			if !block { // let the listener fill the channel and block on the next send
				time.Sleep(100 * time.Millisecond)
				is.Equal(len(c.records), 1)
			}

			cancel() // what the SDK does at Teardown

			select {
			case <-ended:
			case <-time.After(5 * time.Second):
				t.Fatal("listener still running 5s after its context was cancelled")
			}
		})
	}
}

// Stop closes the stream and ends the listener, and a second Stop does not hang.
func TestCDC_StopEndsTheListenerAndIsRepeatable(t *testing.T) { //nolint:paralleltest // goleak inspects the whole process
	is := is.New(t)
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

	c := newTeardownCDC(context.Background(), true)

	ended := make(chan struct{})
	go func() {
		defer close(ended)
		c.listen(context.Background())
	}()

	// Stop only after the listener is blocked in Recv: then the stream ends
	// only if Stop cancels it (stopCh is not looked at until Recv returns).
	select {
	case <-c.reader.(ctxReader).ready:
	case <-time.After(5 * time.Second):
		t.Fatal("the listener never reached Recv")
	}

	is.NoErr(c.Stop(context.Background()))
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("listener still running 5s after Stop")
	}

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		_ = c.Stop(context.Background())
		_ = c.Stop(context.Background())
	}()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("a repeated Stop blocks")
	}
}

// A stream whose context ends for a reason other than Teardown is reported:
// HasNext fails with ErrStopped instead of returning false for ever.
func TestCDC_StreamContextEndIsReportedToHasNext(t *testing.T) { //nolint:paralleltest // goleak inspects the whole process
	is := is.New(t)
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

	c := newTeardownCDC(context.Background(), true)
	go c.listen(context.Background())

	select {
	case <-c.reader.(ctxReader).ready:
	case <-time.After(5 * time.Second):
		t.Fatal("the listener never reached Recv")
	}
	c.cancel() // the stream's context ends, with no Teardown

	var err error
	for range 200 {
		var hasNext bool
		if hasNext, err = c.HasNext(context.Background()); err != nil {
			break
		}
		is.True(!hasNext)
		time.Sleep(10 * time.Millisecond)
	}
	is.True(errors.Is(err, ErrStopped))
}

// Why the stream context ended decides how the stop looks to the SDK, which
// treats only context.Canceled as clean (#178). A stop (cancel) is clean; a
// deadline is not: a stream that ended on its own must still fail loudly.
//
// guard: stop-error-is-context-canceled tests=^TestCDC_StopReasonDecidesWhetherItIsClean$
func TestCDC_StopReasonDecidesWhetherItIsClean(t *testing.T) { //nolint:paralleltest // goleak inspects the whole process
	hasNextError := func(t *testing.T, c *cdc) error {
		t.Helper()

		go c.listen(context.Background())

		for range 300 {
			if _, err := c.HasNext(context.Background()); err != nil {
				return err
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("HasNext never reported the end of the stream")

		return nil
	}

	t.Run("cancelled is clean", func(t *testing.T) { //nolint:paralleltest // goleak inspects the whole process
		is := is.New(t)
		defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

		ctx, cancel := context.WithCancel(context.Background())
		c := newTeardownCDC(ctx, true)
		cancel()

		err := hasNextError(t, c)
		is.True(errors.Is(err, ErrStopped))
		is.True(errors.Is(err, context.Canceled))
	})

	t.Run("a deadline is not clean", func(t *testing.T) { //nolint:paralleltest // goleak inspects the whole process
		is := is.New(t)
		defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		c := newTeardownCDC(ctx, true)

		err := hasNextError(t, c)
		is.True(errors.Is(err, ErrStopped))
		is.True(errors.Is(err, context.DeadlineExceeded))
		is.True(!errors.Is(err, context.Canceled)) // the SDK reports this as a failure
	})
}

// heldReader is a stream whose Recv sees the cancellation only when the test
// releases it, the way a real gRPC stream takes a moment to fail after its
// context is cancelled.
type heldReader struct {
	done    <-chan struct{}
	release chan struct{}
}

func (r heldReader) Recv() ([]*binlogdata.VEvent, error) {
	<-r.done
	<-r.release

	return nil, context.Canceled
}

// lateRecordReader is a stream that, once the test releases it after the
// cancellation, still hands the listener one transaction, then fails as a
// cancelled stream does.
type lateRecordReader struct {
	done    <-chan struct{}
	release chan struct{}
	sent    *bool
}

func (r lateRecordReader) Recv() ([]*binlogdata.VEvent, error) {
	if *r.sent {
		return nil, context.Canceled
	}
	<-r.done
	<-r.release
	*r.sent = true

	return []*binlogdata.VEvent{fieldEvent(), rowEventOf("1"), vgtidEvent("MySQL56/u:1-2")}, nil
}

// Regression test for #191. Between a stop and the listener's report of it,
// HasNext answered "no record, no error", so a passthrough Read on the
// cancelled context returned sdk.ErrBackoffRetry instead of the clean stop, at
// random (TestSource_Stop_PassthroughModeEndsCleanly failed about 1 in 6). Once
// the stream context has ended, HasNext must wait for the listener and then
// report the stop, whether the stop found the listener in Recv or before it.
//
// guard: cdc-hasnext-waits-for-listener-after-stop tests=^TestCDC_HasNextAfterStopWaitsForTheListener$
// guard: cdc-listener-reports-stop-signal tests=^TestCDC_HasNextAfterStopWaitsForTheListener$
func TestCDC_HasNextAfterStopWaitsForTheListener(t *testing.T) {
	t.Parallel()

	type answer struct {
		hasNext bool
		err     error
	}

	for name, inRecv := range map[string]bool{
		"stopped while the listener waits in Recv":     true,
		"stopped before the listener reads the stream": false,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				is := is.New(t)

				c := newTeardownCDC(context.Background(), true)
				release := make(chan struct{})
				c.reader = heldReader{done: c.done, release: release}

				if inRecv {
					go c.listen(context.Background())
					synctest.Wait() // the listener is in Recv
					is.NoErr(c.Stop(context.Background()))
				} else {
					is.NoErr(c.Stop(context.Background()))
					go c.listen(context.Background())
				}

				answered := make(chan answer, 1)
				go func() {
					hasNext, err := c.HasNext(context.Background())
					answered <- answer{hasNext, err}
				}()

				// Every goroutine has answered, ended or is blocked: in
				// particular a listener held in Recv has not reported yet.
				synctest.Wait()
				if inRecv {
					select {
					case a := <-answered:
						t.Fatalf("HasNext answered (%v, %v) before the listener reported the stop", a.hasNext, a.err)
					default:
					}
				}

				close(release)
				a := <-answered
				is.True(!a.hasNext)
				is.True(errors.Is(a.err, ErrStopped))
				is.True(errors.Is(a.err, context.Canceled)) // a clean stop for the SDK
			})
		})
	}

	// The listener's send of a record it got after the cancellation picks at
	// random between the free slot and the closed context, so the case runs
	// many times: a record that made it into the channel must come out before
	// the stop error, never after it (invariant 3).
	t.Run("a record queued after the stop comes out before the stop error", func(t *testing.T) {
		t.Parallel()

		queued := 0
		for range 64 {
			synctest.Test(t, func(t *testing.T) {
				is := is.New(t)

				c := newTeardownCDC(context.Background(), true)
				release := make(chan struct{})
				c.reader = lateRecordReader{done: c.done, release: release, sent: new(bool)}
				go c.listen(context.Background())
				synctest.Wait() // the listener is in Recv
				is.NoErr(c.Stop(context.Background()))

				answered := make(chan answer, 1)
				go func() {
					hasNext, err := c.HasNext(context.Background())
					answered <- answer{hasNext, err}
				}()
				close(release)
				a := <-answered

				if a.hasNext {
					queued++
					rec, err := c.Next(context.Background())
					is.NoErr(err)
					is.Equal(string(rec.Key.Bytes()), `{"int_column":1}`)

					a.hasNext, a.err = c.HasNext(context.Background())
				}
				is.Equal(len(c.records), 0) // nothing left behind the stop error
				is.True(!a.hasNext)
				is.True(errors.Is(a.err, ErrStopped))
				is.True(errors.Is(a.err, context.Canceled))
			})
		}
		t.Logf("record queued after the stop in %d of 64 runs", queued)
		if queued == 0 {
			t.Fatal("no run queued a record after the stop: the case tested nothing")
		}
	})
}
