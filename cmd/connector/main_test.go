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

package main

import (
	"testing"

	"github.com/conduitio-labs/conduit-connector-vitess/internal/grpccodec"
	"google.golang.org/grpc/encoding"
)

// TestMain_ProtoCodecIsReplaced checks the real entry point's import graph:
// once every init of the plugin binary has run, the gRPC "proto" codec is
// grpccodec.Codec, not the one Vitess registers (#196).
func TestMain_ProtoCodecIsReplaced(t *testing.T) {
	t.Parallel()

	if _, ok := encoding.GetCodec(grpccodec.Name).(grpccodec.Codec); !ok {
		t.Fatalf(`the plugin's gRPC "proto" codec is %T, want grpccodec.Codec`, encoding.GetCodec(grpccodec.Name))
	}
}
