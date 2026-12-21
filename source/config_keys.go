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

// Config parameter names.
const (
	ConfigAddress        = "address"
	ConfigBatchSize      = "batchSize"
	ConfigColumns        = "columns"
	ConfigKeyColumn      = "keyColumn"
	ConfigKeyspace       = "keyspace"
	ConfigMaxRetries     = "maxRetries"
	ConfigOrderingColumn = "orderingColumn"
	ConfigPassword       = "password"
	ConfigRetryTimeout   = "retryTimeout"
	ConfigSnapshot       = "snapshot"

	// ConfigSnapshotAllowReplicaLossWindow opts in to a snapshot on a non-primary tablet.
	ConfigSnapshotAllowReplicaLossWindow = "snapshot.allowReplicaLossWindow"
	ConfigTable                          = "table"
	ConfigTabletType                     = "tabletType"
	ConfigUsername                       = "username"
)
