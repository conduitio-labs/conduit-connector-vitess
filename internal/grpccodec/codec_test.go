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

package grpccodec

import (
	"bytes"
	"testing"

	"github.com/conduitio/conduit-connector-protocol/pconnector/v3/toproto"
	connectorv3 "github.com/conduitio/conduit-connector-protocol/proto/connector/v3"
	"github.com/matryer/is"
	"google.golang.org/grpc/encoding"
	"google.golang.org/protobuf/proto"
	"vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/proto/vtgate"
)

// TestVitessCodecRefusesRawMessage pins the premise of this package: the codec
// Vitess registers under "proto" (active here before Register, because this
// package imports servenv) refuses the protocol's Read response. If a Vitess
// upgrade fixes that, this test fails and the package can be reconsidered.
func TestVitessCodecRefusesRawMessage(t *testing.T) { //nolint:paralleltest // must run before Register replaces the codec
	is := is.New(t)

	vitessCodec := encoding.GetCodec(Name)
	if _, ok := vitessCodec.(Codec); ok {
		t.Skip("Register already ran in this test binary")
	}
	_, err := vitessCodec.Marshal(toproto.RawMessage([]byte{0x0a, 0x00}))
	is.True(err != nil) // Vitess's codec refuses an APIv2-only message (#196)
}

// TestRegister_RawMessageMarshals is the regression test for #196: after
// Register, the process-wide "proto" codec marshals the protocol's Read
// response to exactly its pre-marshaled bytes.
func TestRegister_RawMessageMarshals(t *testing.T) { //nolint:paralleltest // replaces the process-wide codec
	is := is.New(t)

	Register()

	payload := []byte{0x0a, 0x03, 0x01, 0x02, 0x03}
	got, err := marshalWithRegistered(toproto.RawMessage(payload))
	is.NoErr(err)
	is.True(bytes.Equal(got, payload)) // raw bytes go out unchanged
}

// TestCodec_VitessMessagesUseVTProto checks that the vtgate client is
// unchanged: a Vitess message is marshaled with MarshalVT and unmarshaled with
// UnmarshalVT, the path Vitess's own codec takes.
func TestCodec_VitessMessagesUseVTProto(t *testing.T) {
	t.Parallel()
	is := is.New(t)

	in := &vtgate.ExecuteRequest{
		Query: &query.BoundQuery{Sql: "select 1 from t where id = :id", BindVariables: map[string]*query.BindVariable{
			"id": {Type: query.Type_INT64, Value: []byte("7")},
		}},
	}
	want, err := in.MarshalVT()
	is.NoErr(err)

	got, err := Codec{}.Marshal(in)
	is.NoErr(err)
	is.True(bytes.Equal(got, want)) // same bytes as MarshalVT

	out := &vtgate.ExecuteRequest{}
	is.NoErr(Codec{}.Unmarshal(got, out))
	is.True(proto.Equal(out, in)) // round trip through UnmarshalVT
}

// TestCodec_APIv2Messages checks the protocol's generated messages: the same
// bytes as protobuf's Marshal, and a round trip.
func TestCodec_APIv2Messages(t *testing.T) {
	t.Parallel()
	is := is.New(t)

	in := &connectorv3.Source_Run_Request{AckPositions: [][]byte{[]byte("p1"), []byte("p2")}}
	want, err := proto.Marshal(in)
	is.NoErr(err)

	got, err := Codec{}.Marshal(in)
	is.NoErr(err)
	is.True(bytes.Equal(got, want))

	out := &connectorv3.Source_Run_Request{}
	is.NoErr(Codec{}.Unmarshal(got, out))
	is.True(proto.Equal(in, out))
}

// TestCodec_RefusesNonMessages checks that a value that is not a protobuf
// message is an error, not a panic or an empty payload.
func TestCodec_RefusesNonMessages(t *testing.T) {
	t.Parallel()
	is := is.New(t)

	_, err := Codec{}.Marshal(struct{}{})
	is.True(err != nil)
	is.True(Codec{}.Unmarshal([]byte{}, &struct{}{}) != nil)
	is.Equal(Codec{}.Name(), "proto")
}

// marshalWithRegistered marshals v with the codec gRPC uses for "proto", looked
// up the way grpc.getCodec does: the V1 registry first, then V2.
func marshalWithRegistered(v any) ([]byte, error) {
	if c := encoding.GetCodec(Name); c != nil {
		return c.Marshal(v)
	}
	b, err := encoding.GetCodecV2(Name).Marshal(v)
	if err != nil {
		return nil, err
	}

	return b.Materialize(), nil
}
