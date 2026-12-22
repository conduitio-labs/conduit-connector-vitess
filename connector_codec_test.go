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

package vitess

import (
	"bytes"
	"testing"

	"github.com/conduitio/conduit-connector-protocol/pconnector/v3/toproto"
	"github.com/matryer/is"
	"google.golang.org/grpc/encoding"
)

// TestConnector_ProtoCodecMarshalsReadResponses is the cheap regression test
// for #196: it links the same packages as cmd/connector (this package and the
// SDK) and checks that, after every init has run, the gRPC "proto" codec the
// plugin server uses marshals the protocol's Read response. It fails if the
// init that calls grpccodec.Register is removed. It needs no vttestserver;
// TestPlugin_SourceDeliversRecordsOverGRPC checks the same over a real plugin.
func TestConnector_ProtoCodecMarshalsReadResponses(t *testing.T) { //nolint:paralleltest // reads the process-wide codec registry
	is := is.New(t)

	payload := []byte{0x0a, 0x03, 0x01, 0x02, 0x03}
	var (
		got []byte
		err error
	)
	// The lookup grpc.getCodec does: the V1 registry first, then V2.
	if c := encoding.GetCodec("proto"); c != nil {
		got, err = c.Marshal(toproto.RawMessage(payload))
	} else {
		var b interface{ Materialize() []byte }
		b, err = encoding.GetCodecV2("proto").Marshal(toproto.RawMessage(payload))
		if err == nil {
			got = b.Materialize()
		}
	}
	is.NoErr(err)                      // the plugin server can send a Read response
	is.True(bytes.Equal(got, payload)) // and sends its bytes unchanged
}
