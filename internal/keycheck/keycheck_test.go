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
	"maps"
	"strings"
	"testing"
)

// fake answers the statements Load runs with rows in the shape vttestserver
// v21 returns. columns and indexes are per shard ("-40"); a shard with no
// entry gets the "" entry.
type fake struct {
	keyspace         string
	shards           []string
	columns, indexes map[string][][]string
	vindexes         [][]string
	fail, failTarget string
	seenTargets      map[string]bool
}

func (f *fake) query(_ context.Context, target, stmt string) ([][]string, error) {
	if f.seenTargets != nil {
		f.seenTargets[target] = true
	}
	if f.fail != "" && strings.Contains(stmt, f.fail) && (f.failTarget == "" || f.failTarget == target) {
		return nil, errors.New("boom")
	}
	shard := ""
	if _, rest, ok := strings.Cut(target, ":"); ok {
		shard, _, _ = strings.Cut(rest, "@")
	}
	pick := func(m map[string][][]string) [][]string {
		if v, ok := m[shard]; ok {
			return v
		}

		return m[""]
	}
	switch {
	case strings.Contains(stmt, "vitess_shards"):
		var rows [][]string
		for _, s := range f.shards {
			rows = append(rows, []string{f.keyspace + "/" + s})
		}

		return append(rows, []string{"other/0"}), nil
	case strings.Contains(stmt, "information_schema.columns"):
		return pick(f.columns), nil
	case strings.Contains(stmt, "information_schema.statistics"):
		return pick(f.indexes), nil
	case strings.Contains(stmt, "vindexes"):
		return f.vindexes, nil
	}

	return nil, errors.New("unexpected " + stmt)
}

// pq1 is (a, b) primary key, u UNIQUE NOT NULL bigint, s UNIQUE NOT NULL
// varchar (0900_ai_ci), sb UNIQUE NOT NULL varchar (0900_bin), vb UNIQUE NOT
// NULL varbinary, n UNIQUE nullable, v plain index, (nn, v) composite unique.
func pq1(keyspace string, shards ...string) *fake {
	return &fake{
		keyspace: keyspace,
		shards:   shards,
		columns: map[string][][]string{"": {
			{"a", "NO", "bigint", ""},
			{"b", "NO", "bigint", ""},
			{"u", "NO", "bigint", ""},
			{"s", "NO", "varchar", "utf8mb4_0900_ai_ci"},
			{"sb", "NO", "varchar", "utf8mb4_0900_bin"},
			{"vb", "NO", "varbinary", ""},
			{"n", "YES", "bigint", ""},
			{"nn", "YES", "bigint", ""},
			{"v", "YES", "varchar", "utf8mb4_0900_ai_ci"},
		}},
		indexes: map[string][][]string{"": {
			{"c2", "0", "1", "nn"},
			{"c2", "0", "2", "v"},
			{"kv", "1", "1", "v"},
			{"PRIMARY", "0", "1", "a"},
			{"PRIMARY", "0", "2", "b"},
			{"un", "0", "1", "n"},
			{"uu", "0", "1", "u"},
			{"us", "0", "1", "s"},
			{"usb", "0", "1", "sb"},
			{"uvb", "0", "1", "vb"},
		}},
	}
}

func TestUnique_Unsharded(t *testing.T) {
	t.Parallel()
	f := pq1("unsharded", "0")
	f.seenTargets = map[string]bool{}
	tbl, err := Load(context.Background(), f.query, "unsharded", "pq1")
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(tbl.PrimaryKey, ","); got != "a,b" {
		t.Fatalf("primary key %q, want a,b", got)
	}
	// In one shard, the unique index and paging share the column's collation.
	for col, want := range map[string]bool{
		"a": false, "b": false, "u": true, "U": true, "s": true, "sb": true, "vb": true,
		"n": false, "nn": false, "v": false, "x": false,
	} {
		if got, why := tbl.Unique(col); got != want {
			t.Errorf("Unique(%q) = %v (%s), want %v", col, got, why, want)
		}
	}
	if !f.seenTargets["unsharded:0@primary"] {
		t.Errorf("schema not read at the shard's primary: %v", f.seenTargets)
	}
}

func TestUnique_ShardedNeedsMatchingPrimaryVindex(t *testing.T) {
	t.Parallel()
	cases := []struct {
		col      string
		vindexes [][]string
		want     bool
	}{
		{"u", [][]string{{"u", "h", "hash", "", ""}}, true},
		{"u", [][]string{{"u", "n", "numeric", "", ""}}, true},
		{"u", [][]string{{"u", "r", "reverse_bits", "", ""}}, true},
		{"u", [][]string{{"u", "x", "xxhash", "", ""}}, false},               // hashes '01' and '1' apart
		{"u", [][]string{{"u", "b", "binary", "", ""}}, false},               // same
		{"s", [][]string{{"s", "x", "xxhash", "", ""}}, false},               // 'a' = 'A' under 0900_ai_ci
		{"s", [][]string{{"s", "x", "unicode_loose_xxhash", "", ""}}, false}, // folding not proven equal to the collation
		{"sb", [][]string{{"sb", "x", "xxhash", "", ""}}, true},              // NO PAD binary collation
		{"sb", [][]string{{"sb", "h", "hash", "", ""}}, false},
		{"vb", [][]string{{"vb", "b", "binary_md5", "", ""}}, true},
		{"vb", [][]string{{"vb", "u", "unicode_loose_md5", "", ""}}, true},
		{"u", [][]string{{"u", "lk", "lookup", "", ""}}, false},
		{"u", [][]string{{"u", "nv", "null", "", ""}}, false},
		{"u", [][]string{{"u", "sm", "numeric_static_map", "", ""}}, false},
		{"u", [][]string{{"a", "h", "hash", "", ""}, {"u", "lk", "lookup_unique", "", ""}}, false}, // u not primary
		{"u", [][]string{{"u, n", "mc", "multicol", "", ""}}, false},
		{"v", [][]string{{"v", "x", "xxhash", "", ""}}, false}, // vindex without a unique index
		{"u", nil, false},
	}
	for _, tc := range cases {
		f := pq1("test", "-40", "40-")
		f.vindexes = tc.vindexes
		tbl, err := Load(context.Background(), f.query, "test", "pq1")
		if err != nil {
			t.Fatal(err)
		}
		if got, why := tbl.Unique(tc.col); got != tc.want {
			t.Errorf("Unique(%q) with %q = %v (%s), want %v", tc.col, tc.vindexes, got, why, tc.want)
		}
	}
}

func TestUnique_EveryShardMustPass(t *testing.T) {
	t.Parallel()
	f := pq1("test", "-40", "40-80", "80-")
	f.vindexes = [][]string{{"u", "h", "hash", "", ""}}
	f.seenTargets = map[string]bool{}
	// Shard 40-80 lost the unique index on u (a DDL applied to it only).
	other := map[string][][]string{"40-80": {{"PRIMARY", "0", "1", "a"}, {"PRIMARY", "0", "2", "b"}}}
	maps.Copy(f.indexes, other)
	tbl, err := Load(context.Background(), f.query, "test", "pq1")
	if err != nil {
		t.Fatal(err)
	}
	if ok, _ := tbl.Unique("u"); ok {
		t.Error("u without its index on shard 40-80: unique, want refused")
	}
	for _, s := range []string{"-40", "40-80", "80-"} {
		if !f.seenTargets["test:"+s+"@primary"] {
			t.Errorf("shard %s not read at its primary: %v", s, f.seenTargets)
		}
	}
}

func TestLoad_FailsClosed(t *testing.T) { //nolint:paralleltest // sets the package retryDelay
	retryDelay = 0
	for _, tc := range []struct{ stmt, target string }{
		{"information_schema.columns", ""},
		{"information_schema.statistics", ""},
		{"information_schema.columns", "test:40-@primary"}, // one shard unreadable
		{"vitess_shards", ""},
		{"vindexes", ""},
	} {
		f := pq1("test", "-40", "40-")
		f.fail, f.failTarget = tc.stmt, tc.target
		if _, err := Load(context.Background(), f.query, "test", "pq1"); err == nil {
			t.Errorf("%s failing on %q: no error", tc.stmt, tc.target)
		}
	}

	f := pq1("unsharded", "0")
	f.columns = map[string][][]string{}
	if _, err := Load(context.Background(), f.query, "unsharded", "pq1"); err == nil {
		t.Error("missing table: no error")
	}

	f = pq1("unsharded")
	if _, err := Load(context.Background(), f.query, "unsharded", "pq1"); err == nil {
		t.Error("keyspace with no shards: no error")
	}

	f = pq1("test", "-40", "40-")
	f.indexes["40-"] = [][]string{{"PRIMARY", "0", "1", "a"}}
	if _, err := Load(context.Background(), f.query, "test", "pq1"); err == nil {
		t.Error("primary key differs between shards: no error")
	}
}
