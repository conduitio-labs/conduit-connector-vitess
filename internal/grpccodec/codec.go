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

// Package grpccodec replaces the process-wide gRPC "proto" codec that Vitess
// registers with one that also marshals the connector protocol's messages.
//
// gRPC keeps one codec per name for the whole process, shared by every server
// and client in it. vitess.io/vitess/go/vt/servenv registers its vtprotoCodec
// under "proto" from init, and the vtgate client packages this connector needs
// (vtgateconn, grpcvtgateconn, grpcclient) import servenv, so the package
// cannot be left out. That codec accepts only vtproto messages and
// github.com/golang/protobuf (APIv1) messages. The plugin's own gRPC server,
// which Conduit talks to, sends each source Read response as the protocol's
// toproto.RawMessage, an APIv2 message with no ProtoMessage method, so the
// Vitess codec refused every one of them and the standalone plugin could not
// deliver a single record (#196).
//
// The codec here keeps Vitess's behaviour for every message Vitess's codec
// accepted and adds the APIv2 messages it refused:
//
//   - a vtproto message (every Vitess RPC message) is marshaled with MarshalVT
//     and unmarshaled with UnmarshalVT, as before, so the vtgate client is
//     unchanged;
//   - any other message is marshaled through google.golang.org/protobuf with
//     AllowPartial, which is what github.com/golang/protobuf's Marshal and
//     Unmarshal (used by the Vitess codec) do, so the bytes are the same;
//   - an APIv1 message without ProtoReflect is adapted with protoadapt.
//
// Register must run after servenv's init. Go runs a package's init only after
// the inits of every package it imports, so the connector's root package,
// which imports the source and destination (and through them servenv), calls
// Register from its init. This package imports servenv too, so its own
// ordering does not depend on the caller.
package grpccodec

import (
	"fmt"

	"google.golang.org/grpc/encoding"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"
	_ "vitess.io/vitess/go/vt/servenv" // registers the codec Register replaces; imported to order the inits
)

// Name is the gRPC codec name this package registers, the default codec name
// every gRPC server and client in the process uses.
const Name = "proto"

// vtprotoMessage is the fast path of Vitess's generated messages, the same
// interface Vitess's codec checks first.
type vtprotoMessage interface {
	MarshalVT() ([]byte, error)
	UnmarshalVT([]byte) error
}

// Codec is a gRPC codec for vtproto, APIv2 and APIv1 protobuf messages. It
// is safe for concurrent use.
type Codec struct{}

var (
	marshalOptions   = proto.MarshalOptions{AllowPartial: true}
	unmarshalOptions = proto.UnmarshalOptions{AllowPartial: true}
)

// Marshal returns the wire bytes of v. It fails only when v is not a protobuf
// message.
func (Codec) Marshal(v any) ([]byte, error) {
	switch m := v.(type) {
	case vtprotoMessage:
		return m.MarshalVT()
	case proto.Message:
		return marshalOptions.Marshal(m)
	case protoadapt.MessageV1:
		return marshalOptions.Marshal(protoadapt.MessageV2Of(m))
	default:
		return nil, fmt.Errorf("grpccodec: cannot marshal %T: not a protobuf message", v)
	}
}

// Unmarshal parses data into v, replacing its contents. It fails when v is
// not a protobuf message or data is not a valid encoding of it.
func (Codec) Unmarshal(data []byte, v any) error {
	switch m := v.(type) {
	case vtprotoMessage:
		return m.UnmarshalVT(data)
	case proto.Message:
		return unmarshalOptions.Unmarshal(data, m)
	case protoadapt.MessageV1:
		return unmarshalOptions.Unmarshal(data, protoadapt.MessageV2Of(m))
	default:
		return fmt.Errorf("grpccodec: cannot unmarshal into %T: not a protobuf message", v)
	}
}

// Name returns "proto".
func (Codec) Name() string { return Name }

// Register installs Codec as the process-wide "proto" codec, replacing the one
// Vitess registers. Like encoding.RegisterCodec, it is meant to be called from
// an init function and is not safe to call while RPCs are in flight.
func Register() {
	encoding.RegisterCodec(Codec{})
}
