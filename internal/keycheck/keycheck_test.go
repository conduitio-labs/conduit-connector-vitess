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

package keycheck

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// fake answers the statements Load runs with the rows vttestserver v21
// returned for the same tables (see the PR for the captured output).
type fake struct {
	columns, indexes, shards, vindexes [][]string
	fail                               string
}

func (f fake) query(_ context.Context, stmt string) ([][]string, error) {
	if f.fail != "" && strings.Contains(stmt, f.fail) {
		return nil, errors.New("boom")
	}
	switch {
	case strings.Contains(stmt, "information_schema.columns"):
		return f.columns, nil
	case strings.Contains(stmt, "information_schema.statistics"):
		return f.indexes, nil
	case strings.Contains(stmt, "vitess_shards"):
		return f.shards, nil
	case strings.Contains(stmt, "vindexes"):
		return f.vindexes, nil
	}

	return nil, errors.New("unexpected " + stmt)
}

// pq1 is (a, b) primary key, u UNIQUE NOT NULL, n UNIQUE nullable, v plain
// index, (nn, v) composite unique.
var pq1 = fake{
	columns: [][]string{{"a", "NO"}, {"b", "NO"}, {"u", "NO"}, {"n", "YES"}, {"nn", "YES"}, {"v", "YES"}},
	indexes: [][]string{
		{"c2", "0", "1", "nn"},
		{"c2", "0", "2", "v"},
		{"kv", "1", "1", "v"},
		{"PRIMARY", "0", "1", "a"},
		{"PRIMARY", "0", "2", "b"},
		{"un", "0", "1", "n"},
		{"uu", "0", "1", "u"},
	},
	shards: [][]string{{"test/-40"}, {"test/40-80"}, {"unsharded/0"}},
}

func TestUnique_Unsharded(t *testing.T) {
	t.Parallel()
	tbl, err := Load(context.Background(), pq1.query, "unsharded", "pq1")
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(tbl.PrimaryKey, ","); got != "a,b" {
		t.Fatalf("primary key %q, want a,b", got)
	}
	for col, want := range map[string]bool{"a": false, "b": false, "u": true, "U": true, "n": false, "nn": false, "v": false, "x": false} {
		if got, why := tbl.Unique(col); got != want {
			t.Errorf("Unique(%q) = %v (%s), want %v", col, got, why, want)
		}
	}
}

func TestUnique_ShardedNeedsUniqueVindex(t *testing.T) {
	t.Parallel()
	f := pq1
	f.vindexes = [][]string{{"u", "xxh", "xxhash", "", ""}, {"n", "lk", "lookup", "", ""}}
	tbl, err := Load(context.Background(), f.query, "test", "pq1")
	if err != nil {
		t.Fatal(err)
	}
	if ok, why := tbl.Unique("u"); !ok {
		t.Errorf("u with hash vindex: %s", why)
	}
	for _, vindexes := range [][][]string{
		{{"u", "lk", "lookup", "", ""}},                                       // not a sharding vindex
		{{"u", "nv", "null", "", ""}},                                         // not proven
		{{"u", "sm", "numeric_static_map", "", ""}},                           // not proven
		{{"a", "hash", "hash", "", ""}, {"u", "lk", "lookup_unique", "", ""}}, // u not primary
		{{"u, n", "mc", "multicol", "", ""}},                                  // several columns
	} {
		f.vindexes = vindexes
		tbl, err = Load(context.Background(), f.query, "test", "pq1")
		if err != nil {
			t.Fatal(err)
		}
		if ok, _ := tbl.Unique("u"); ok {
			t.Errorf("u with vindexes %q: unique, want refused", vindexes)
		}
	}
	// A primary vindex on a column without a unique index proves nothing.
	f.vindexes = [][]string{{"v", "hash", "hash", "", ""}}
	tbl, err = Load(context.Background(), f.query, "test", "pq1")
	if err != nil {
		t.Fatal(err)
	}
	if ok, _ := tbl.Unique("v"); ok {
		t.Error("v with a hash vindex and no unique index: unique, want refused")
	}
	f.vindexes = [][]string{{"u", "lk", "lookup", "", ""}}
	tbl, err = Load(context.Background(), f.query, "test", "pq1")
	if err != nil {
		t.Fatal(err)
	}
	if ok, _ := tbl.Unique("u"); ok {
		t.Error("u with a non-unique lookup vindex is unique per shard only")
	}
}

func TestLoad_FailsClosed(t *testing.T) { //nolint:paralleltest // sets the package retryDelay
	retryDelay = 0
	for _, stmt := range []string{"information_schema.columns", "information_schema.statistics", "vitess_shards", "vindexes"} {
		f := pq1
		f.fail = stmt
		if _, err := Load(context.Background(), f.query, "test", "pq1"); err == nil {
			t.Errorf("%s failing: no error", stmt)
		}
	}
	f := pq1
	f.columns = nil
	if _, err := Load(context.Background(), f.query, "unsharded", "pq1"); err == nil {
		t.Error("missing table: no error")
	}
	f = pq1
	f.shards = [][]string{{"other/0"}}
	if _, err := Load(context.Background(), f.query, "unsharded", "pq1"); err == nil {
		t.Error("keyspace with no shards: no error")
	}
}
