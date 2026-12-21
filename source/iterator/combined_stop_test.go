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

	"github.com/matryer/is"
)

func newTestCombined(newCDC func(context.Context, cdcParams) (*cdc, error)) *Combined {
	return &Combined{snapshot: &snapshot{}, newCDC: newCDC}
}

func newTestCDC() *cdc {
	return &cdc{stopCh: make(chan struct{}, 1)}
}

// Invariant 7: shutdown never leaks what a concurrent switch is opening.
// The SDK can call Teardown while a Read is in flight (conduit-connector-sdk#449):
// Stop runs after the switch began opening the CDC vstream and before it
// finished. The new iterator must then be closed by the switch, because Stop
// never saw it.
func TestCombined_StopDuringSwitchClosesNewCDC(t *testing.T) {
	t.Parallel()

	is := is.New(t)
	ctx := context.Background()

	started, release := make(chan struct{}), make(chan struct{})
	opened := newTestCDC()
	c := newTestCombined(func(context.Context, cdcParams) (*cdc, error) {
		close(started)
		<-release

		return opened, nil
	})

	done := make(chan error, 1)
	go func() {
		_, err := c.switchToCDCIterator(ctx)
		done <- err
	}()

	<-started // the switch is opening the iterator
	is.NoErr(c.Stop(ctx))
	close(release)

	err := <-done
	is.True(errors.Is(err, ErrStopped))
	is.Equal(len(opened.stopCh), 1) // the iterator the switch opened was closed
	_, cdcIter := c.iterators()
	is.True(cdcIter == nil) // and not kept
}

// Stop and the switch run on different goroutines under SDK v0.18; both touch
// the iterator fields. Must fail under -race without the mutex.
func TestCombined_StopRacesSwitch(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	for range 200 {
		c := newTestCombined(func(context.Context, cdcParams) (*cdc, error) {
			return newTestCDC(), nil
		})

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _ = c.switchToCDCIterator(ctx)
		}()
		go func() {
			defer wg.Done()
			_ = c.Stop(ctx)
		}()
		wg.Wait()
	}
}

// A switch that fails because Stop closed the connection under it reports
// ErrStopped, not an "init cdc iterator" error.
func TestCombined_SwitchFailureAfterStopIsErrStopped(t *testing.T) {
	t.Parallel()

	is := is.New(t)
	ctx := context.Background()

	started, release := make(chan struct{}), make(chan struct{})
	c := newTestCombined(func(context.Context, cdcParams) (*cdc, error) {
		close(started)
		<-release

		return nil, errors.New("rpc error: client connection is closing")
	})

	done := make(chan error, 1)
	go func() {
		_, err := c.switchToCDCIterator(ctx)
		done <- err
	}()

	<-started
	is.NoErr(c.Stop(ctx))
	close(release)
	is.True(errors.Is(<-done, ErrStopped))

	// Without a Stop the same failure is a real error.
	c2 := newTestCombined(func(context.Context, cdcParams) (*cdc, error) {
		return nil, errors.New("dial failed")
	})
	_, err := c2.switchToCDCIterator(ctx)
	is.True(err != nil && !errors.Is(err, ErrStopped))
}
