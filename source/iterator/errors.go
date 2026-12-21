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

import "errors"

var (
	// ErrNoInitializedIterator occurs when the Combined iterator has no any initialized underlying iterators.
	ErrNoInitializedIterator = errors.New("no initialized iterator")
	// ErrFindAllShardsInKeyspaceReturnedNothing occurs when the vtctl's FindAllShardsInKeyspace command returned nothing.
	ErrFindAllShardsInKeyspaceReturnedNothing = errors.New("FindAllShardsInKeyspace returned nothing")
	// ErrNoIterator occurs when the [Combined] iterator doesn't have any underlying iterators ([Snapshot] or [CDC]).
	ErrNoIterator = errors.New("combined doesn't have an iterator")
	// ErrStopped occurs when the [Combined] iterator is stopped while it switches to the cdc iterator.
	ErrStopped = errors.New("combined iterator is stopped")
)
