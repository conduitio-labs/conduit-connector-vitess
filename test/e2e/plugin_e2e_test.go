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

// Package e2e runs the connector the way Conduit does: as a standalone plugin
// process, over the connector protocol's gRPC, with the protocol's own client.
// It is the only test that crosses the plugin's gRPC boundary; every other
// test calls the connector in-process, which is how #196 (no record could be
// sent to Conduit, v0.2.0 included) reached a release.
//
// This package must not link Vitess: the test process plays Conduit, and
// Vitess replaces the process-wide gRPC "proto" codec. TestNoVitessInTestProcess
// checks that. Table setup goes through the vtexec helper process instead.
package e2e

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-protocol/pconnector"
	"github.com/conduitio/conduit-connector-protocol/pconnector/client"
	"github.com/conduitio/conduit-connector-protocol/pconnutils"
	"github.com/hashicorp/go-hclog"
	"github.com/matryer/is"
)

// keyspace is the unsharded keyspace of test/docker-compose.yml. An unsharded
// keyspace needs no vindex and no schema tracking for the snapshot query.
const keyspace = "unsharded"

// TestNoVitessInTestProcess keeps the test process free of Vitess, so the
// plugin's gRPC peer uses gRPC's standard codec, as Conduit does.
func TestNoVitessInTestProcess(t *testing.T) {
	t.Parallel()
	is := is.New(t)

	out, err := exec.Command("go", "list", "-deps", "-test", ".").Output()
	is.NoErr(err)
	for _, line := range strings.Split(string(out), "\n") {
		if line == "vitess.io/vitess/go/vt/servenv" {
			t.Fatalf("the e2e test process links %s; it must play Conduit, which does not", line)
		}
	}
}

// TestPlugin_SourceDeliversRecordsOverGRPC builds cmd/connector, starts it as
// a plugin with the protocol's client (what Conduit uses), snapshots a table
// with three rows and checks that all three records arrive over gRPC. Before
// the fix for #196 the first Read response failed to marshal in the plugin
// ("message is *toproto.rawMessage, must satisfy the vtprotoMessage
// interface") and no record arrived.
func TestPlugin_SourceDeliversRecordsOverGRPC(t *testing.T) { //nolint:paralleltest // one vttestserver
	address := os.Getenv("VITESS_ADDRESS")
	if address == "" {
		t.Skip("VITESS_ADDRESS env var must be set")
	}
	is := is.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	env := setUp(ctx, t, address)
	table := env.newTable(ctx, t,
		"insert into %s (id, name) values (1, 'a'), (2, 'b'), (3, 'c')",
	)
	raw := env.dispense(t, "source", table)
	src, ok := raw.(interface {
		pconnector.SourcePlugin
		NewStream() pconnector.SourceRunStream
	})
	is.True(ok) // the protocol client's source plugin

	_, err := src.Configure(ctx, pconnector.SourceConfigureRequest{Config: config.Config{
		"address":                            address,
		"keyspace":                           keyspace,
		"table":                              table,
		"tabletType":                         "primary",
		"orderingColumn":                     "id",
		"keyColumn":                          "id",
		"sdk.schema.extract.key.enabled":     "false",
		"sdk.schema.extract.payload.enabled": "false",
	}})
	is.NoErr(err)
	_, err = src.LifecycleOnCreated(ctx, pconnector.SourceLifecycleOnCreatedRequest{})
	is.NoErr(err)
	_, err = src.Open(ctx, pconnector.SourceOpenRequest{})
	is.NoErr(err)

	// The run stream has its own context: cancelling it after the stop ends
	// the plugin's ack loop, as Conduit's closing of the stream does.
	runCtx, runCancel := context.WithCancel(ctx)
	defer runCancel()
	stream := src.NewStream()
	is.NoErr(src.Run(runCtx, stream))

	got := map[string]opencdc.Operation{}
	var positions []opencdc.Position
	receive := func(done func() bool) {
		t.Helper()
		for !done() {
			resp, err := stream.Client().Recv()
			if err != nil {
				t.Fatalf("receive records over gRPC (have %v): %v", got, err)
			}
			for _, r := range resp.Records {
				after, ok := r.Payload.After.(opencdc.StructuredData)
				if !ok {
					t.Fatalf("record payload is %T, want structured data", r.Payload.After)
				}
				got[toString(after["id"])] = r.Operation
				positions = append(positions, r.Position)
			}
		}
	}

	// The snapshot: StreamExecute through the vtgate client under the
	// replaced codec, records out through the plugin's gRPC server.
	receive(func() bool { return len(got) == 3 })
	is.Equal(got, map[string]opencdc.Operation{
		"1": opencdc.OperationSnapshot,
		"2": opencdc.OperationSnapshot,
		"3": opencdc.OperationSnapshot,
	})

	// Change capture: VStream through the vtgate client under the replaced
	// codec. If the snapshot has not finished, row 4 can also arrive as a
	// snapshot record first; the change stream, which starts from the GTID
	// captured before the snapshot, delivers the create either way.
	env.exec(ctx, t, "insert into "+table+" (id, name) values (4, 'd')")
	receive(func() bool { return got["4"] == opencdc.OperationCreate })

	is.NoErr(stream.Client().Send(pconnector.SourceRunRequest{AckPositions: positions}))
	_, err = src.Stop(ctx, pconnector.SourceStopRequest{})
	is.NoErr(err)
	runCancel()
	_, err = src.Teardown(ctx, pconnector.SourceTeardownRequest{})
	is.NoErr(err) // the plugin shuts down cleanly after the stream ends
}

// TestPlugin_DestinationWritesRecordsOverGRPC builds cmd/connector, starts it
// as a plugin with the protocol's client, writes three records through the
// destination and reads the rows back from vtgate. Before the fix for #196 the
// plugin's destination could not decode the first batch Conduit sent
// ("message is *fromproto.RecordsReceiver, must satisfy the vtprotoMessage
// interface") and no row was written.
func TestPlugin_DestinationWritesRecordsOverGRPC(t *testing.T) { //nolint:paralleltest // one vttestserver
	address := os.Getenv("VITESS_ADDRESS")
	if address == "" {
		t.Skip("VITESS_ADDRESS env var must be set")
	}
	is := is.New(t)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	env := setUp(ctx, t, address)
	table := env.newTable(ctx, t)
	raw := env.dispense(t, "destination", table)
	dst, ok := raw.(interface {
		pconnector.DestinationPlugin
		NewStream() pconnector.DestinationRunStream
	})
	is.True(ok) // the protocol client's destination plugin

	_, err := dst.Configure(ctx, pconnector.DestinationConfigureRequest{Config: config.Config{
		"address":                            address,
		"keyspace":                           keyspace,
		"table":                              table,
		"tabletType":                         "primary",
		"keyColumn":                          "id",
		"sdk.schema.extract.key.enabled":     "false",
		"sdk.schema.extract.payload.enabled": "false",
	}})
	is.NoErr(err)
	_, err = dst.LifecycleOnCreated(ctx, pconnector.DestinationLifecycleOnCreatedRequest{})
	is.NoErr(err)
	_, err = dst.Open(ctx, pconnector.DestinationOpenRequest{})
	is.NoErr(err)

	runCtx, runCancel := context.WithCancel(ctx)
	defer runCancel()
	stream := dst.NewStream()
	is.NoErr(dst.Run(runCtx, stream))

	var records []opencdc.Record
	for i, name := range []string{"a", "b", "c"} {
		id := int64(i + 1)
		records = append(records, opencdc.Record{
			Position:  opencdc.Position("p" + strconv.FormatInt(id, 10)),
			Operation: opencdc.OperationCreate,
			Key:       opencdc.StructuredData{"id": id},
			Payload:   opencdc.Change{After: opencdc.StructuredData{"id": id, "name": name}},
		})
	}
	is.NoErr(stream.Client().Send(pconnector.DestinationRunRequest{Records: records}))

	acked := map[string]bool{}
	for len(acked) < len(records) {
		resp, err := stream.Client().Recv()
		if err != nil {
			t.Fatalf("receive acks over gRPC (have %v): %v", acked, err)
		}
		for _, ack := range resp.Acks {
			if ack.Error != "" {
				t.Fatalf("record %s nacked: %s", ack.Position, ack.Error)
			}
			acked[string(ack.Position)] = true
		}
	}

	rows := env.exec(ctx, t, "select id, name from "+table+" order by id")
	is.Equal(rows, "1\ta\n2\tb\n3\tc\n") // every acked record is in the table

	_, err = dst.Stop(ctx, pconnector.DestinationStopRequest{LastPosition: records[len(records)-1].Position})
	is.NoErr(err)
	runCancel()
	_, err = dst.Teardown(ctx, pconnector.DestinationTeardownRequest{})
	is.NoErr(err)
}

// env is a built plugin and vtexec helper against one vttestserver.
type env struct {
	address, target, plugin, vtexec string
}

func setUp(ctx context.Context, t *testing.T, address string) env {
	t.Helper()
	dir := t.TempDir()

	return env{
		address: address,
		target:  keyspace + "@primary",
		plugin:  goBuild(ctx, t, dir, "conduit-connector-vitess", "../../cmd/connector"),
		vtexec:  goBuild(ctx, t, dir, "vtexec", "./vtexec"),
	}
}

// newTable creates a table no earlier run used, runs the given statements on
// it (%s is the table name), and drops it when the test ends.
func (e env) newTable(ctx context.Context, t *testing.T, stmts ...string) string {
	t.Helper()
	table := "e2e_" + strconv.FormatInt(time.Now().UnixNano(), 36)
	all := []string{"create table " + table + " (id bigint not null, name varchar(32), primary key (id))"}
	for _, stmt := range stmts {
		all = append(all, fmt.Sprintf(stmt, table))
	}
	e.exec(ctx, t, all...)
	t.Cleanup(func() { //nolint:contextcheck // cleanup runs after the test context is cancelled
		cctx, ccancel := context.WithTimeout(context.Background(), time.Minute)
		defer ccancel()
		_ = exec.CommandContext(cctx, e.vtexec, e.address, e.target, "drop table if exists "+table).Run() //nolint:gosec // test-built helper and a test-generated table name
	})

	return table
}

// exec runs statements through vtexec and returns the rows it printed.
func (e env) exec(ctx context.Context, t *testing.T, stmts ...string) string {
	t.Helper()

	return runCmd(ctx, t, e.vtexec, append([]string{e.address, e.target}, stmts...)...)
}

// dispense starts the plugin as Conduit does and returns the protocol
// client's plugin of the given kind ("source" or "destination").
func (e env) dispense(t *testing.T, kind, table string) any {
	t.Helper()
	is := is.New(t)

	logger := nilSafeLogger{hclog.New(&hclog.LoggerOptions{Name: "plugin", Output: testWriter{t}, Level: hclog.Warn})}
	pc, err := client.New(logger, e.plugin,
		client.WithEnvVar(pconnector.EnvConduitConnectorID, "e2e:"+kind+":"+table),
		client.WithEnvVar(pconnector.EnvConduitConnectorLogLevel, "warn"),
		client.WithEnvVar(pconnutils.EnvConduitConnectorToken, "e2e-token"),
		// The schema service is not used: schema extraction is off in the
		// tests. gRPC dials lazily, so an address nobody listens on is fine.
		client.WithEnvVar(pconnutils.EnvConduitConnectorUtilitiesGRPCTarget, "127.0.0.1:1"),
	)
	is.NoErr(err)
	t.Cleanup(pc.Kill)

	rpc, err := pc.Client()
	is.NoErr(err)
	raw, err := rpc.Dispense(kind)
	is.NoErr(err)

	return raw
}

func goBuild(ctx context.Context, t *testing.T, dir, name, pkg string) string {
	t.Helper()
	out := filepath.Join(dir, name)
	runCmd(ctx, t, "go", "build", "-o", out, pkg)

	return out
}

func runCmd(ctx context.Context, t *testing.T, name string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(ctx, name, args...) //nolint:gosec // go and test-built binaries with test-generated arguments
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s: %v\n%s", name, err, stderr.String())
	}

	return string(out)
}

func toString(v any) string {
	switch v := v.(type) {
	case int64:
		return strconv.FormatInt(v, 10)
	case int32:
		return strconv.FormatInt(int64(v), 10)
	case int:
		return strconv.Itoa(v)
	case uint64:
		return strconv.FormatUint(v, 10)
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	case string:
		return v
	case []byte:
		return string(v)
	default:
		return ""
	}
}

// nilSafeLogger accepts the nil StandardWriter options that client.New passes;
// hclog's own logger dereferences them.
type nilSafeLogger struct{ hclog.Logger }

func (l nilSafeLogger) StandardWriter(opts *hclog.StandardLoggerOptions) io.Writer {
	if opts == nil {
		opts = &hclog.StandardLoggerOptions{}
	}

	return l.Logger.StandardWriter(opts)
}

// testWriter sends the plugin's logs to the test log.
type testWriter struct{ t *testing.T }

func (w testWriter) Write(p []byte) (int, error) {
	w.t.Log(string(p))

	return len(p), nil
}
