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
	"errors"
	"fmt"
)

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

// Stable error codes of the source's start-position handling. They are public:
// agents and runbooks match on them.
const (
	// CodePositionMissingGTID is returned when a saved snapshot position has no
	// start GTID (it was written by v0.1.x, which resolved the CDC start after
	// the snapshot). Continuing would start CDC from "now" and lose the writes
	// made while the snapshot ran.
	CodePositionMissingGTID = "vitess.source.position_missing_gtid"
	// CodePositionCurrentGTID is returned when a saved position holds the GTID
	// "current" for a shard.
	CodePositionCurrentGTID = "vitess.source.position_current_gtid"
	// CodeInvalidAddress is returned when address is not hostname:port.
	CodeInvalidAddress = "vitess.source.invalid_address"
	// CodeInvalidTabletType is returned when tabletType is not a known tablet type.
	CodeInvalidTabletType = "vitess.source.invalid_tablet_type"
	// CodeSnapshotOnNonPrimary is returned when a snapshot is configured with a
	// tablet type other than an explicit primary and the loss window was not
	// accepted.
	CodeSnapshotOnNonPrimary = "vitess.source.snapshot_on_non_primary"
	// CodeGTIDCaptureFailed is returned when the per-shard GTID set could not be
	// read before the snapshot started.
	CodeGTIDCaptureFailed = "vitess.source.gtid_capture_failed"
	// CodeGTIDUnavailable is returned when vtgate cannot stream from the saved
	// or captured GTID, for example because the binary logs that hold it were
	// purged.
	CodeGTIDUnavailable = "vitess.source.gtid_unavailable"
	// CodeKeyColumnMissing is returned when an update has no value for the key
	// column in its row images, so the source cannot tell whether the update
	// changed the key (and must delete the row under the old key, #187).
	CodeKeyColumnMissing = "vitess.source.key_column_missing"
	// CodeStartPositionLost is returned when the source opens with no saved
	// position and this is not the connector's first start (Conduit did not
	// call LifecycleOnCreated before the Open). The changes made since the
	// first start cannot be proven delivered, and starting again from the
	// present could skip them (#186). Two cases are refused although nothing
	// was lost, because the source cannot tell them apart from a lost start
	// point: a first start whose Open failed (Conduit marks the connector as
	// started before Open and keeps the mark), and a restart before any record
	// was acknowledged (for example a table with no change yet). Those two
	// refusals stay until the source has a durable start point (#195). The
	// crash window in which Conduit calls LifecycleOnCreated twice is a
	// different gap, ConduitIO/conduit#3813, and its fix does not remove them.
	CodeStartPositionLost = "vitess.source.start_position_lost"
	// CodeCompositePrimaryKey is returned at Open when the table's primary key
	// has more than one column and the key column is not unique on its own:
	// keyed by one column, rows that share it are merged, a delete of one
	// removes the others at the destination, and a change of another key
	// column looks like an update of the same row. Multi-column keys: #43, #199.
	CodeCompositePrimaryKey = "vitess.source.composite_primary_key"
	// CodeKeyColumnNotUnique is returned at Open when the column records are
	// keyed by does not identify one row (no unique index on it alone,
	// nullable, or unique per shard only in a sharded keyspace).
	CodeKeyColumnNotUnique = "vitess.source.key_column_not_unique"
	// CodeOrderingColumnNotUnique is returned at Open, when a snapshot will
	// run, if the snapshot's ordering column does not identify one row:
	// keyset paging skips rows that share a value across a page (#198).
	CodeOrderingColumnNotUnique = "vitess.source.ordering_column_not_unique"
	// CodeKeyUniquenessUnknown is returned at Open when the table's keys cannot
	// be read (missing table, no privilege, vtgate error): the source cannot
	// prove its key and ordering columns unique, so it does not start.
	CodeKeyUniquenessUnknown = "vitess.source.key_uniqueness_unknown"
)

// CodedError is an error with a stable code and a suggested fix.
type CodedError struct {
	Code    string
	Message string
	Fix     string
	// Path is the configuration parameter the error is about, if any.
	Path string
	Err  error
}

// Error implements error.
func (e *CodedError) Error() string {
	s := fmt.Sprintf("%s: %s", e.Code, e.Message)
	if e.Path != "" {
		s += fmt.Sprintf(" (config %q)", e.Path)
	}
	if e.Err != nil {
		s += ": " + e.Err.Error()
	}

	return s + ". Fix: " + e.Fix
}

// Unwrap returns the underlying error.
func (e *CodedError) Unwrap() error { return e.Err }

// Configuration paths that coded errors name. The source package defines the
// same names as Config* constants; it imports this package, so they are
// repeated here.
const (
	pathKeyColumn      = "keyColumn"
	pathOrderingColumn = "orderingColumn"
	pathTable          = "table"
)

// CodeOf returns the code of the first [CodedError] in err's chain, or "".
func CodeOf(err error) string {
	var ce *CodedError
	if errors.As(err, &ce) {
		return ce.Code
	}

	return ""
}
