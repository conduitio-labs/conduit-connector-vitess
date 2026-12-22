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

// Command vtexec runs SQL statements against a vtgate for the end-to-end
// plugin test. It is a separate process so that the test process, which plays
// Conduit, does not link Vitess: Vitess replaces the process-wide gRPC "proto"
// codec, and Conduit does not.
//
// Usage: vtexec ADDRESS KEYSPACE@TABLET_TYPE STATEMENT...
//
// The rows a statement returns are printed to stdout, one per line, values
// separated by tabs. Each statement is retried for up to 90 s while vtgate answers
// FAILED_PRECONDITION (the vschema of a table that was just created is still
// loading).
package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/proto/query"
	_ "vitess.io/vitess/go/vt/vtgate/grpcvtgateconn" // registers the "grpc" dialer
	"vitess.io/vitess/go/vt/vtgate/vtgateconn"
)

func main() {
	if len(os.Args) < 4 {
		fmt.Fprintln(os.Stderr, "usage: vtexec ADDRESS KEYSPACE@TABLET_TYPE STATEMENT...")
		os.Exit(2)
	}
	if err := run(os.Args[1], os.Args[2], os.Args[3:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(address, target string, stmts []string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	conn, err := vtgateconn.DialProtocol(ctx, "grpc", address)
	if err != nil {
		return fmt.Errorf("dial vtgate: %w", err)
	}
	defer conn.Close()

	session := conn.Session(target, &query.ExecuteOptions{IncludedFields: query.ExecuteOptions_ALL})
	for _, stmt := range stmts {
		var (
			res     *sqltypes.Result
			lastErr error
		)
		for deadline := time.Now().Add(90 * time.Second); time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
			if res, lastErr = session.Execute(ctx, stmt, nil); lastErr == nil || !strings.Contains(lastErr.Error(), "FAILED_PRECONDITION") {
				break
			}
		}
		if lastErr != nil {
			return fmt.Errorf("execute %q: %w", stmt, lastErr)
		}
		for _, row := range res.Rows {
			vals := make([]string, len(row))
			for i, v := range row {
				vals[i] = v.ToString()
			}
			fmt.Println(strings.Join(vals, "\t"))
		}
	}

	return nil
}
