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

package destination

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/conduitio-labs/conduit-connector-vitess/destination/writer"
	"github.com/conduitio-labs/conduit-connector-vitess/retrydialer"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"

	"google.golang.org/grpc"
	"vitess.io/vitess/go/vt/grpcclient"
	"vitess.io/vitess/go/vt/vitessdriver"
)

//go:generate mockgen -package mock -source ./destination.go -destination ./mock/destination.go

// Writer defines a writer interface needed for the Destination.
type Writer interface {
	Write(ctx context.Context, record opencdc.Record) error
	Close() error
}

// Destination Vitess Connector persists records to a MySQL database via VTgate instance.
type Destination struct {
	sdk.UnimplementedDestination

	writer Writer
	config Config
	keys   *keyChecker
	// keyCheckTTL, if set, replaces keyCheckTTL (tests only).
	keyCheckTTL time.Duration
}

// NewDestination creates new instance of the Destination.
func NewDestination() sdk.Destination {
	return sdk.DestinationWithMiddleware(&Destination{})
}

// Config returns the Destination configuration, which the SDK parses and validates.
func (d *Destination) Config() sdk.DestinationConfig {
	return &d.config
}

// Open makes sure everything is prepared to receive records. It refuses, with
// a coded error, a configured key column that does not identify one row of the
// configured table (see package keycheck); records that name another table or
// key column are checked the same way on first use.
func (d *Destination) Open(ctx context.Context) error {
	configuration := vitessdriver.Configuration{
		Address: d.config.Address,
		Target:  strings.Join([]string{d.config.Keyspace, d.config.TabletType}, "@"),
		GRPCDialOptions: []grpc.DialOption{
			grpc.WithContextDialer(func(ctx context.Context, address string) (net.Conn, error) {
				return retrydialer.DialWithRetries(ctx, d.config.MaxRetries, d.config.RetryTimeout, address)
			}),
		},
	}

	if d.config.Username != "" && d.config.Password != "" {
		configuration.GRPCDialOptions = append(configuration.GRPCDialOptions,
			grpc.WithPerRPCCredentials(
				&grpcclient.StaticAuthClientCreds{
					Username: d.config.Username,
					Password: d.config.Password,
				},
			),
		)
	}

	db, err := vitessdriver.OpenWithConfiguration(configuration)
	if err != nil {
		return fmt.Errorf("connect to vtgate: %w", err)
	}

	if err = db.PingContext(ctx); err != nil {
		return fmt.Errorf("ping vtgate: %w", err)
	}

	keys := newKeyChecker(func(target string) (*sql.DB, error) {
		c := configuration
		c.Target = target

		return vitessdriver.OpenWithConfiguration(c) //nolint:wrapcheck // keycheck wraps it
	}, d.config.Keyspace)
	d.keys = keys
	if d.keyCheckTTL > 0 {
		keys.ttl = d.keyCheckTTL
	}
	if err := keys.check(ctx, d.config.Table, d.config.KeyColumn); err != nil {
		_ = db.Close()
		_ = keys.close()

		return err
	}

	d.writer, err = writer.NewWriter(ctx, writer.Params{
		DB:        db,
		Table:     d.config.Table,
		KeyColumn: d.config.KeyColumn,
		CheckKey:  keys.check,
		ForgetKey: keys.forget,
	})
	if err != nil {
		return fmt.Errorf("init writer: %w", err)
	}

	return nil
}

// Write writes a record into a Destination.
func (d *Destination) Write(ctx context.Context, records []opencdc.Record) (int, error) {
	for i, record := range records {
		if err := d.writer.Write(ctx, record); err != nil {
			return i, fmt.Errorf("write record: %w", err)
		}
	}

	return len(records), nil
}

// Teardown gracefully closes connections.
func (d *Destination) Teardown(context.Context) error {
	var errs []error
	if d.writer != nil {
		errs = append(errs, d.writer.Close())
	}
	if d.keys != nil {
		errs = append(errs, d.keys.close())
	}

	return errors.Join(errs...)
}
