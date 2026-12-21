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
	"encoding/json"
	"fmt"
	"strings"

	"github.com/conduitio/conduit-commons/opencdc"
	"vitess.io/vitess/go/vt/proto/binlogdata"
)

// Mode defines an iterator mode.
type Mode string

const (
	// ModeSnapshot represents a snapshot iterator mode.
	ModeSnapshot = "snapshot"
	// ModeCDC represents a CDC iterator mode.
	ModeCDC = "cdc"
)

// PositionVersion is the version of the serialized position written by this
// release. Version 0 (the field is absent) is a v0.1.x position.
//
// Version 2 adds the start GTIDs to snapshot positions: ShardGtids is the
// per-shard GTID set captured before the snapshot began, and CDC starts from
// it. A v0.1.x snapshot position has none, and is refused with
// [CodePositionMissingGTID]; v0.1.x CDC positions carry real GTIDs and are
// read unchanged.
const PositionVersion = 2

// Position is a combined iterator's position.
type Position struct {
	// Version is the position format version, see [PositionVersion].
	Version int  `json:"version,omitempty"`
	Mode    Mode `json:"mode"`
	// Keyspace holds a name of a VTGate keyspace that the connector interact with.
	// Mode: snapshot, cdc.
	Keyspace string `json:"keyspace"`
	// LastProcessedElementValue is a value of the element
	// at which the iterator stopped reading rows.
	// The iterator will continue reading from the element if it's not empty.
	// Mode: snapshot, cdc.
	LastProcessedElementValue any `json:"last_processed_element_value,omitempty"`
	// ShardGtids holds a list of shards which the connector will read events from.
	// Mode cdc: the GTID reached so far. Mode snapshot (version 2): the GTID set
	// captured before the snapshot began, where CDC starts once it is done.
	ShardGtids []*binlogdata.ShardGtid `json:"shard_gtids,omitempty"`
	// TxGtid is the GTID set after the commit of the transaction the record
	// belongs to, and TxRow the record's index in that transaction. Together
	// they make every record's position unique; resume ignores both.
	// Mode: cdc.
	TxGtid string `json:"tx_gtid,omitempty"`
	TxRow  int    `json:"tx_row,omitempty"`
}

// MarshalSDKPosition marshals the underlying position into a opencdc.Position as JSON bytes.
func (p *Position) MarshalSDKPosition() (opencdc.Position, error) {
	p.Version = PositionVersion

	positionBytes, err := json.Marshal(p)
	if err != nil {
		return nil, fmt.Errorf("marshal position: %w", err)
	}

	return opencdc.Position(positionBytes), nil
}

// checkStartGTID returns [CodePositionMissingGTID] for a position that cannot
// tell where CDC must start: it is the position of a snapshot (or of anything
// else) without a GTID. Invariants 2 and 3: the connector never starts CDC from
// "now" in its place.
func (p *Position) checkStartGTID() error {
	if len(p.ShardGtids) > 0 {
		// Invariant 3: "current" is not a point to resume from. v0.1.x started
		// change capture at "current" on every shard, and vtgate replaces it
		// only for a shard that has sent a GTID, so a saved position can still
		// hold it for a quiet shard; resuming starts that shard at "now" and
		// loses its writes made while the source was down (#176).
		// guard: position-current-gtid-fails-closed tests=^TestSource_Open_CurrentGTIDPositionFailsClosed$
		for _, g := range p.ShardGtids {
			if strings.EqualFold(g.GetGtid(), defaultInitialGtid) {
				return &CodedError{
					Code: CodePositionCurrentGTID,
					Path: "position.shard_gtids",
					Message: fmt.Sprintf("the saved %s position holds the GTID %q for shard %s of keyspace %s; "+
						"resuming from it would start that shard at the present and lose the writes made while the source was down",
						p.Mode, g.GetGtid(), g.GetShard(), g.GetKeyspace()),
					Fix: "this position was written by connector v0.1.x before shard " + g.GetShard() + " had any change. " +
						"Reset the source's position (delete and recreate the source connector) and start it again; " +
						"a snapshot-enabled source re-reads the table, and a change-only source starts from the current GTID",
				}
			}
		}

		return nil
	}

	origin := fmt.Sprintf("it has position version %d and no shard_gtids", p.Version)
	if p.Version < PositionVersion {
		origin = "it was written by connector v0.1.x, which did not save the start GTID"
	}

	return &CodedError{
		Code: CodePositionMissingGTID,
		Message: fmt.Sprintf("the saved %s position has no start GTID (%s); "+
			"resuming would start change capture from now and lose the writes made while the snapshot ran", p.Mode, origin),
		Fix: "restart the snapshot: stop the pipeline and reset the source's position (delete and recreate the source connector), " +
			"then start it. The destination upserts by key, so re-reading the table is safe; rows deleted upstream " +
			"during the earlier snapshot are not removed from the destination",
	}
}

// ParsePosition converts an opencdc.Position into a Position.
func ParsePosition(sdkPosition opencdc.Position) (*Position, error) {
	var position Position

	if sdkPosition == nil {
		return nil, nil //nolint:nilnil // this is fine.
	}

	if err := json.Unmarshal(sdkPosition, &position); err != nil {
		return nil, fmt.Errorf("unmarshal opencdc.Position into Position: %w", err)
	}

	return &position, nil
}
