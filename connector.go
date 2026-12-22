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

//go:generate conn-sdk-cli specgen

// Package vitess implements Vitess connector for Conduit.
// It provides both, a source and a destination Vitess connector.
package vitess

import (
	_ "embed"

	"github.com/conduitio-labs/conduit-connector-vitess/destination"
	"github.com/conduitio-labs/conduit-connector-vitess/internal/grpccodec"
	"github.com/conduitio-labs/conduit-connector-vitess/source"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// init replaces the gRPC "proto" codec that Vitess registers process-wide,
// which refuses the protocol's source Read responses and destination Write
// requests (#196). It runs after the inits of every package this one imports,
// servenv's included; cmd/connector imports only this package and the SDK,
// which this package also imports.
//
// guard: grpc-proto-codec-accepts-raw-message tests=^(TestMain_ProtoCodecIsReplaced|TestConnector_ProtoCodecMarshalsReadResponses|TestConnector_ProtoCodecUnmarshalsWriteRequests|TestPlugin_SourceDeliversRecordsOverGRPC|TestPlugin_DestinationWritesRecordsOverGRPC)$
func init() { //nolint:gochecknoinits // must run after the inits of servenv and every other dependency
	grpccodec.Register()
}

//go:embed connector.yaml
var specs string

// version is set during the build process (i.e. the Makefile and the publish
// workflow, with -X). It follows Go's convention for module versions: the
// letter v followed by a semantic version.
var version = "(devel)"

var Connector = sdk.Connector{
	NewSpecification: sdk.YAMLSpecification(specs, version),
	NewSource:        source.NewSource,
	NewDestination:   destination.NewDestination,
}
