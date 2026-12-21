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
	"os"

	sdk "github.com/conduitio/conduit-connector-sdk"
)

// configureSource parses cfg into the source's config the way the SDK does at
// runtime, against the parameters in the generated connector.yaml, so tests
// see the real defaults and validations.
func configureSource(ctx context.Context, c sdk.Source, cfg map[string]string) error {
	raw, err := os.ReadFile("../connector.yaml")
	if err != nil {
		return fmt.Errorf("read connector.yaml: %w", err)
	}
	spec, err := sdk.ParseYAMLSpecification(ctx, string(raw), "")
	if err != nil {
		return fmt.Errorf("parse connector.yaml: %w", err)
	}

	return sdk.Util.ParseConfig(ctx, cfg, c.Config(), spec.SourceParams)
}

// openFirstRun opens s the way Conduit starts a connector that was just
// created: LifecycleOnCreated, then Open with no position. An Open with no
// position on its own is a restart before the first ack, which the source
// refuses (#186).
func openFirstRun(ctx context.Context, s sdk.Source) error {
	if err := s.LifecycleOnCreated(ctx, nil); err != nil {
		return err
	}

	return s.Open(ctx, nil)
}
