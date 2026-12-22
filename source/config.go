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

package source

import (
	"context"
	"fmt"

	"github.com/conduitio-labs/conduit-connector-vitess/config"
	"github.com/conduitio-labs/conduit-connector-vitess/source/iterator"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// Config holds source specific configurable values.
type Config struct {
	sdk.DefaultSourceMiddleware

	config.Config

	// OrderingColumn is a name of a column that the connector will use for ordering rows.
	// When a snapshot runs, it must identify one row: a UNIQUE or PRIMARY KEY
	// index on it alone, NOT NULL, and in a sharded keyspace the primary vindex on
	// it. Otherwise Open fails with vitess.source.ordering_column_not_unique.
	OrderingColumn string `json:"orderingColumn" validate:"required"`
	// KeyColumn is a column name that records should use for their Key fields.
	// It must identify one row (as for orderingColumn). If empty, the table's
	// primary key is used when it has one column. A table whose primary key has
	// several columns is refused unless keyColumn names a column that is unique on
	// its own (vitess.source.composite_primary_key).
	// Max length is 64, see [MySQL Identifier Length Limits].
	//
	// [MySQL Identifier Length Limits]: https://dev.mysql.com/doc/refman/8.0/en/identifier-length.html
	KeyColumn string `json:"keyColumn"`
	// Columns is a comma separated list of column names that should be included in each Record's payload.
	Columns []string `json:"columns"`
	// BatchSize is a size of rows batch.
	BatchSize int `json:"batchSize" validate:"gt=0,lt=100001" default:"1000"`
	// Snapshot determines whether or not the connector will take a snapshot
	// of the entire collection before starting CDC mode.
	Snapshot bool `json:"snapshot" default:"true"`
	// SnapshotAllowReplicaLossWindow lets a snapshot run with a tabletType
	// other than primary. It accepts a window in which changes can be lost:
	// VTGate picks a random healthy tablet for every query, and a replica up
	// to 30 seconds behind counts as healthy, so the GTID captured before the
	// snapshot and the snapshot batches can come from tablets at different
	// points in the binlog. Changes between them are neither in the snapshot
	// nor replayed by change capture. Leave it false unless that is acceptable.
	SnapshotAllowReplicaLossWindow bool `json:"snapshot.allowReplicaLossWindow" default:"false"`
}

// Validate executes manual validations beyond what is defined in struct tags.
// The SDK calls it after the configuration is parsed.
func (c *Config) Validate(ctx context.Context) error {
	if err := c.DefaultSourceMiddleware.Validate(ctx); err != nil {
		return err //nolint:wrapcheck // the SDK error carries its own context
	}

	// Run the shared validation here as well: the destination does, the source
	// did not (#169), so address and tabletType were never checked and
	// tabletType never defaulted to primary as documented.
	if err := c.validateShared(); err != nil {
		return err
	}

	if err := c.validate(); err != nil {
		return fmt.Errorf("error validating configuration: %w", err)
	}

	return nil
}

// validateShared applies the documented tabletType default (primary when
// omitted or empty, lower-cased otherwise) and runs the checks shared with the
// destination. address and tabletType errors are coded and name the config path.
func (c *Config) validateShared() error {
	if !config.ValidAddress(c.Address) {
		return &iterator.CodedError{
			Code: iterator.CodeInvalidAddress, Path: ConfigAddress,
			Message: fmt.Sprintf("address %q is not in the form hostname:port", c.Address),
			Fix:     "set address to the VTGate gRPC address, for example localhost:15991",
		}
	}

	tabletType, ok := config.NormalizeTabletType(c.TabletType)
	if !ok {
		return &iterator.CodedError{
			Code: iterator.CodeInvalidTabletType, Path: ConfigTabletType,
			Message: fmt.Sprintf("unknown tablet type %q", c.TabletType),
			Fix:     "set tabletType to a Vitess tablet type: primary, replica or rdonly",
		}
	}
	c.TabletType = tabletType

	if err := c.Config.Validate(); err != nil {
		return fmt.Errorf("error validating configuration: %w", err)
	}

	return nil
}

func (c *Config) validate() error {
	if len(c.OrderingColumn) > 64 {
		return fmt.Errorf("%s value must be less than or equal to %d", ConfigOrderingColumn, 64)
	}

	if len(c.KeyColumn) > 64 {
		return fmt.Errorf("%s value must be less than or equal to %d", ConfigKeyColumn, 64)
	}

	var containsOrderingColumn bool
	for _, col := range c.Columns {
		if len(col) > 64 {
			return fmt.Errorf("%s value must be less than or equal to %d", ConfigOrderingColumn, 64)
		}
		if col == c.OrderingColumn {
			containsOrderingColumn = true
		}
	}

	if !containsOrderingColumn && len(c.Columns) > 0 {
		return fmt.Errorf("%v value must contains values of these fields: %v", ConfigColumns, ConfigOrderingColumn)
	}

	return nil
}
