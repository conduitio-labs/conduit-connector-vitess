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
	"fmt"
	"os"

	sdk "github.com/conduitio/conduit-connector-sdk"
)

// configureDestination parses cfg into the destination's config the way the SDK does at
// runtime, against the parameters in the generated connector.yaml, so tests
// see the real defaults and validations.
func configureDestination(ctx context.Context, c sdk.Destination, cfg map[string]string) error {
	raw, err := os.ReadFile("../connector.yaml")
	if err != nil {
		return fmt.Errorf("read connector.yaml: %w", err)
	}
	spec, err := sdk.ParseYAMLSpecification(ctx, string(raw), "")
	if err != nil {
		return fmt.Errorf("parse connector.yaml: %w", err)
	}

	return sdk.Util.ParseConfig(ctx, cfg, c.Config(), spec.DestinationParams)
}
