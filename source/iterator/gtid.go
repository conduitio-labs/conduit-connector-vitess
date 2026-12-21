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

	"vitess.io/vitess/go/vt/proto/binlogdata"
	"vitess.io/vitess/go/vt/proto/query"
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
		return nil, gtidCaptureError(keyspace, err)
	}

	gtids := make([]*binlogdata.ShardGtid, 0, len(shards))
	for _, shard := range shards {
		// keyspace:shard@tabletType routes the query to that shard.
		target := fmt.Sprintf("%s:%s@%s", keyspace, shard, tabletType)
		session := conn.Session(target, &query.ExecuteOptions{IncludedFields: query.ExecuteOptions_ALL})

		result, err := session.Execute(ctx, queryGTIDExecuted, nil)
		if err != nil {
			return nil, gtidCaptureError(keyspace, fmt.Errorf("shard %s: %w", shard, err))
		}

		if len(result.Rows) != 1 || len(result.Rows[0]) != 1 {
			return nil, gtidCaptureError(keyspace, fmt.Errorf("shard %s: unexpected result of %q", shard, queryGTIDExecuted))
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

func gtidCaptureError(keyspace string, err error) error {
	return &CodedError{
		Code:    CodeGTIDCaptureFailed,
		Message: fmt.Sprintf("could not read the current GTID of keyspace %q before the snapshot", keyspace),
		Fix: "check that vtgate and vtctld are reachable at the configured address and that the connector's user may run " +
			"\"select @@global.gtid_executed\" on the primary or replica tablets; the source does not start without a start GTID",
		Err: err,
	}
}
