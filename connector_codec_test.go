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

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-protocol/pconnector"
	"github.com/conduitio/conduit-connector-protocol/pconnector/v3/fromproto"
	"github.com/conduitio/conduit-connector-protocol/pconnector/v3/toproto"
	"github.com/matryer/is"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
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

// TestConnector_ProtoCodecUnmarshalsWriteRequests is the destination half of
// #196: the plugin's destination server receives each batch from Conduit into
// the protocol's fromproto.RecordsReceiver (APIv2 only, no ProtoMessage), which
// Vitess's codec refuses, so v0.2.0's destination could not receive a record
// either. It decodes a Destination.Run.Request envelope, built the way
// Conduit's client builds it, with the registered codec.
func TestConnector_ProtoCodecUnmarshalsWriteRequests(t *testing.T) { //nolint:paralleltest // reads the process-wide codec registry
	is := is.New(t)

	want := []opencdc.Record{{
		Position:  opencdc.Position("p1"),
		Operation: opencdc.OperationCreate,
		Metadata:  opencdc.Metadata{"opencdc.collection": "t"},
		Key:       opencdc.StructuredData{"id": int64(1)},
		Payload:   opencdc.Change{After: opencdc.StructuredData{"id": int64(1), "name": "a"}},
	}}
	wire, err := toproto.DestinationRunRequestBytes(nil, pconnector.DestinationRunRequest{Records: want})
	is.NoErr(err)

	recv := fromproto.NewDestinationRunRequestReceiver()
	// The lookup grpc.getCodec does: the V1 registry first, then V2.
	if c := encoding.GetCodec("proto"); c != nil {
		err = c.Unmarshal(wire, recv)
	} else {
		err = encoding.GetCodecV2("proto").Unmarshal(mem.BufferSlice{mem.SliceBuffer(wire)}, recv)
	}
	is.NoErr(err)        // the plugin server can receive a Write batch
	is.NoErr(recv.Err()) // and decode its records
	is.Equal(len(recv.Records()), 1)
	got := recv.Records()[0]
	is.Equal(string(got.Position), "p1")
	is.Equal(got.Operation, opencdc.OperationCreate)
	is.Equal(got.Payload.After, want[0].Payload.After)
}
