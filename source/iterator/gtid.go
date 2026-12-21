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
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	sdk "github.com/conduitio/conduit-connector-sdk"
	"vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/topo/topoproto"
	"vitess.io/vitess/go/vt/vtctl/vtctlclient"
	"vitess.io/vitess/go/vt/vtgate/vtgateconn"
)

const (
	// findAllShardsInKeyspaceCommand is a name for vtctl's FindAllShardsInKeyspace command.
	findAllShardsInKeyspaceCommand = "FindAllShardsInKeyspace"

	// queryGTIDExecuted reads the set of GTIDs a shard's tablet has executed.
	queryGTIDExecuted = "select @@global.gtid_executed"

	// gtidFlavorPrefix is the Vitess position prefix of a MySQL 5.6+ GTID set.
	gtidFlavorPrefix = "MySQL56/"
)

// listShards executes vtctl's FindAllShardsInKeyspace command and returns the
// names of the shards, sorted.
func listShards(ctx context.Context, address, keyspace string) ([]string, error) {
	vtctlClient, err := vtctlclient.New(ctx, address)
	if err != nil {
		return nil, fmt.Errorf("vtctlclient connect: %w", err)
	}
	defer vtctlClient.Close()

	// for more details,
	// see https://vitess.io/docs/14.0/reference/programs/vtctldclient/vtctldclient_findallshardsinkeyspace/
	eventStream, err := vtctlClient.ExecuteVtctlCommand(
		ctx, []string{findAllShardsInKeyspaceCommand, keyspace}, defaultVtctlCommandTimeout,
	)
	if err != nil {
		return nil, fmt.Errorf("execute FindAllShardsInKeyspace vtctl command: %w", err)
	}

	event, err := eventStream.Recv()
	if err != nil {
		return nil, fmt.Errorf("receive FindAllShardsInKeyspace vtctl command result: %w", err)
	}

	eventStr := event.GetValue()
	if eventStr == "" {
		return nil, ErrFindAllShardsInKeyspaceReturnedNothing
	}

	shardsInfo := make(map[string]any)
	if err := json.Unmarshal([]byte(eventStr), &shardsInfo); err != nil {
		return nil, fmt.Errorf("unmarshal shards info: %w", err)
	}

	shards := make([]string, 0, len(shardsInfo))
	for shard := range shardsInfo {
		shards = append(shards, shard)
	}
	sort.Strings(shards)

	return shards, nil
}

// captureShardGtids reads the executed GTID set of every shard of the keyspace,
// from the tablet type the snapshot reads from. It must run before the first
// snapshot read: CDC then starts from these GTIDs, so every change made while
// the snapshot runs is replayed after it (at-least-once; a change the snapshot
// also saw is delivered twice).
//
// Invariant 3: a failure here stops the source. It never falls back to
// "current", which would lose the writes made during the snapshot.
func captureShardGtids(
	ctx context.Context, conn *vtgateconn.VTGateConn, address, keyspace, tabletType string,
) ([]*binlogdata.ShardGtid, error) {
	shards, err := listShards(ctx, address, keyspace)
	if err != nil {
		return nil, gtidCaptureError(keyspace, "address", err)
	}

	if len(shards) == 0 {
		// An empty set would leave every position without a start GTID.
		return nil, gtidCaptureError(keyspace, "keyspace", fmt.Errorf("keyspace %q has no shards", keyspace))
	}

	gtids := make([]*binlogdata.ShardGtid, 0, len(shards))
	for _, shard := range shards {
		// keyspace:shard@tabletType routes the query to that shard.
		target := fmt.Sprintf("%s:%s@%s", keyspace, shard, tabletType)
		session := conn.Session(target, &query.ExecuteOptions{IncludedFields: query.ExecuteOptions_ALL})

		result, err := session.Execute(ctx, queryGTIDExecuted, nil)
		if err != nil {
			return nil, gtidCaptureError(keyspace, "tabletType", fmt.Errorf("shard %s: %w", shard, err))
		}

		if len(result.Rows) != 1 || len(result.Rows[0]) != 1 {
			return nil, gtidCaptureError(keyspace, "tabletType", fmt.Errorf("shard %s: unexpected result of %q", shard, queryGTIDExecuted))
		}

		gtids = append(gtids, &binlogdata.ShardGtid{
			Keyspace: keyspace,
			Shard:    shard,
			Gtid:     gtidFlavorPrefix + normalizeGTIDSet(result.Rows[0][0].ToString()),
		})
	}

	return gtids, nil
}

// normalizeGTIDSet removes the line breaks and spaces MySQL puts between the
// UUID sets of @@gtid_executed.
func normalizeGTIDSet(s string) string {
	return strings.NewReplacer("\n", "", "\r", "", " ", "").Replace(s)
}

func gtidCaptureError(keyspace, path string, err error) error {
	return &CodedError{
		Path:    path,
		Code:    CodeGTIDCaptureFailed,
		Message: fmt.Sprintf("could not read the current GTID of keyspace %q before the snapshot", keyspace),
		Fix: "check that vtgate and vtctld are reachable at the configured address and that the connector's user may run " +
			"\"select @@global.gtid_executed\" on the primary or replica tablets; the source does not start without a start GTID",
		Err: err,
	}
}

// snapshotRuns reports whether opening with these params reads a snapshot: a
// fresh start, or a resume of a snapshot position. A CDC position never does.
func snapshotRuns(params CombinedParams) bool {
	return params.Snapshot && (params.Position == nil || params.Position.Mode == ModeSnapshot)
}

// checkSnapshotTabletType refuses a snapshot whose tablet type is not an
// explicit primary. An empty tabletType counts as not primary: VTGate fills it
// from its own configurable default. CDC-only pipelines (snapshot off, or
// resuming CDC) may use any tablet type.
//
// VTGate picks a random healthy tablet per query and treats a replica up to 30
// seconds behind as healthy, so the captured GTID and the snapshot batches can
// come from tablets at different binlog positions; changes between them are
// lost. allowReplicaLossWindow accepts that, loudly.
func checkSnapshotTabletType(ctx context.Context, params CombinedParams) error {
	if !snapshotRuns(params) || isPrimary(params.TabletType) {
		return nil
	}

	shown := params.TabletType
	if shown == "" {
		shown = "(empty, VTGate default)"
	}

	if params.AllowReplicaLossWindow {
		sdk.Logger(ctx).Warn().
			Str("tabletType", shown).
			Msg("snapshot on a non-primary tablet type: changes made while the snapshot starts can be lost " +
				"(snapshot.allowReplicaLossWindow is set); VTGate may read the start GTID and the snapshot " +
				"batches from different tablets, and a replica up to 30s behind counts as healthy")

		return nil
	}

	return &CodedError{
		Code: CodeSnapshotOnNonPrimary,
		Path: "tabletType",
		Message: fmt.Sprintf("the snapshot is enabled with tabletType %s; VTGate reads from a random healthy tablet "+
			"of that type, so the start GTID and the snapshot batches can come from tablets at different binlog "+
			"positions and changes in between are lost", shown),
		Fix: "set tabletType: primary, or disable the snapshot (snapshot: false), or set " +
			"snapshot.allowReplicaLossWindow: true and accept the loss window",
	}
}

// isPrimary reports whether tabletType is the primary by the Vitess enum, so
// the alias "master" counts. An empty or unknown value is not primary.
func isPrimary(tabletType string) bool {
	parsed, err := topoproto.ParseTabletType(tabletType)

	return err == nil && parsed == topodata.TabletType_PRIMARY
}
