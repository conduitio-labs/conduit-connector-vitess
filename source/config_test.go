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
	"errors"
	"fmt"
	"testing"

	"github.com/conduitio-labs/conduit-connector-vitess/config"
	"github.com/conduitio-labs/conduit-connector-vitess/source/iterator"
)

func TestConfigValidate(t *testing.T) {
	t.Parallel()

	type args struct {
		cfg *Config
	}
	tests := []struct {
		name    string
		args    args
		wantErr error
	}{
		{
			name: "success, no error",
			args: args{
				cfg: &Config{
					Config: config.Config{
						Address:  "localhost:15999",
						Table:    "users",
						Keyspace: "test",
					},
					OrderingColumn: "id",
					KeyColumn:      "id",
					Columns:        []string{"id", "name", "age"},
					BatchSize:      200,
				},
			},
			wantErr: nil,
		},
		{
			name: "fail, columns has an invalid element",
			args: args{
				cfg: &Config{
					Config: config.Config{
						Address:  "localhost:15999",
						Table:    "users",
						Keyspace: "test",
					},
					OrderingColumn: "id",
					KeyColumn:      "id",
					Columns:        []string{"id", "verylongnameinordertofailthetestverylongnameinordertofailthetesta"},
				},
			},
			wantErr: fmt.Errorf("%s value must be less than or equal to %d", ConfigOrderingColumn, 64),
		},
		{
			name: "fail, columns doesn't contain ordering column",
			args: args{
				cfg: &Config{
					Config: config.Config{
						Address:  "localhost:15999",
						Table:    "users",
						Keyspace: "test",
					},
					OrderingColumn: "created_at",
					KeyColumn:      "id",
					Columns:        []string{"id", "name"},
				},
			},
			wantErr: fmt.Errorf("%v value must contains values of these fields: %v", ConfigColumns, ConfigOrderingColumn),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.args.cfg.validate()
			if err != nil && tt.wantErr != nil && err.Error() != tt.wantErr.Error() {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestConfig_AllowReplicaLossWindowParses(t *testing.T) {
	t.Parallel()

	base := map[string]string{
		ConfigAddress: "localhost:15999", ConfigTable: "t", ConfigKeyspace: "k", ConfigOrderingColumn: "id",
	}

	def := &Source{}
	if err := configureSource(context.Background(), def, base); err != nil {
		t.Fatal(err)
	}
	if def.config.SnapshotAllowReplicaLossWindow {
		t.Fatal("the opt-in must default to false")
	}

	base[ConfigSnapshotAllowReplicaLossWindow] = "true"
	set := &Source{}
	if err := configureSource(context.Background(), set, base); err != nil {
		t.Fatal(err)
	}
	if !set.config.SnapshotAllowReplicaLossWindow {
		t.Fatal("snapshot.allowReplicaLossWindow=true was not parsed")
	}
}

func TestConfig_TabletTypeDefaultAndValidation(t *testing.T) {
	t.Parallel()

	base := func(tabletType *string) map[string]string {
		m := map[string]string{
			ConfigAddress: "localhost:15999", ConfigTable: "t", ConfigKeyspace: "k", ConfigOrderingColumn: "id",
		}
		if tabletType != nil {
			m[ConfigTabletType] = *tabletType
		}

		return m
	}
	str := func(s string) *string { return &s }

	tests := []struct {
		name     string
		cfg      map[string]string
		wantType string
		wantCode string
		wantPath string
	}{
		{name: "omitted means primary", cfg: base(nil), wantType: "primary"},
		{name: "explicit empty string means primary", cfg: base(str("")), wantType: "primary"},
		{name: "replica is kept", cfg: base(str("replica")), wantType: "replica"},
		{name: "case is normalised", cfg: base(str("RDONLY")), wantType: "rdonly"},
		{name: "master is the alias of primary", cfg: base(str("master")), wantType: "primary"},
		{name: "MASTER is the alias of primary", cfg: base(str("MASTER")), wantType: "primary"},
		{name: "invalid tablet type", cfg: base(str("bogus")), wantCode: iterator.CodeInvalidTabletType, wantPath: "tabletType"},
		{
			name: "invalid address",
			cfg: map[string]string{
				ConfigAddress: "not-an-address", ConfigTable: "t", ConfigKeyspace: "k", ConfigOrderingColumn: "id",
			},
			wantCode: iterator.CodeInvalidAddress, wantPath: "address",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := &Source{}
			err := configureSource(context.Background(), s, tt.cfg)
			if tt.wantCode == "" {
				if err != nil {
					t.Fatal(err)
				}
				if s.config.TabletType != tt.wantType {
					t.Fatalf("tabletType = %q, want %q", s.config.TabletType, tt.wantType)
				}

				return
			}

			var ce *iterator.CodedError
			if !errors.As(err, &ce) {
				t.Fatalf("want a coded error, got %v", err)
			}
			if ce.Code != tt.wantCode || ce.Path != tt.wantPath {
				t.Fatalf("got code %q path %q, want %q %q", ce.Code, ce.Path, tt.wantCode, tt.wantPath)
			}
		})
	}
}

func TestConfig_AddressForms(t *testing.T) {
	t.Parallel()

	tests := []struct {
		addr string
		ok   bool
	}{
		{"localhost:15991", true},
		{"10.0.0.1:15991", true},
		{"[::1]:15991", true},
		{"vtgate_svc:15991", true}, // docker-compose style service name
		{"vtgate.default.svc:15991", true},
		{"localhost", false},     // missing port
		{"localhost:", false},    // empty port
		{"localhost:abc", false}, // bad port
		{"localhost:0", false},
		{"localhost:65536", false},
		{":15991", false}, // no host
		{"::1:15991", false},
	}
	for _, tt := range tests {
		t.Run(tt.addr, func(t *testing.T) {
			t.Parallel()

			s := &Source{}
			err := configureSource(context.Background(), s, map[string]string{
				ConfigAddress: tt.addr, ConfigTable: "t", ConfigKeyspace: "k", ConfigOrderingColumn: "id",
			})
			if tt.ok != (err == nil) {
				t.Fatalf("address %q: ok=%v, err=%v", tt.addr, tt.ok, err)
			}
			if !tt.ok && iterator.CodeOf(err) != iterator.CodeInvalidAddress {
				t.Fatalf("address %q: want %s, got %v", tt.addr, iterator.CodeInvalidAddress, err)
			}
		})
	}
}
