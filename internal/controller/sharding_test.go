package controller

import (
	"fmt"
	"testing"
)

func TestShardFilter_NilIsPermissive(t *testing.T) {
	var s *ShardFilter
	if !s.Owns("default", "my-pod") {
		t.Fatal("nil ShardFilter should own everything")
	}
}

func TestShardFilter_SingleShard(t *testing.T) {
	s := NewShardFilter(0, 1)
	if !s.Owns("default", "my-pod") {
		t.Fatal("single-shard filter should own everything")
	}
}

func TestShardFilter_Partitioning(t *testing.T) {
	const total uint32 = 4
	resources := []struct{ ns, name string }{
		{"default", "pod-a"},
		{"default", "pod-b"},
		{"kube-system", "coredns"},
		{"production", "api-server"},
		{"staging", "worker-0"},
		{"staging", "worker-1"},
		{"staging", "worker-2"},
		{"staging", "worker-3"},
		{"monitoring", "prometheus"},
		{"monitoring", "grafana"},
	}

	owned := make([][]string, total)
	for id := uint32(0); id < total; id++ {
		s := NewShardFilter(id, total)
		for _, r := range resources {
			if s.Owns(r.ns, r.name) {
				owned[id] = append(owned[id], fmt.Sprintf("%s/%s", r.ns, r.name))
			}
		}
	}

	// Every resource must be owned by exactly one shard.
	seen := make(map[string]int)
	for shardIdx, keys := range owned {
		for _, k := range keys {
			if prev, ok := seen[k]; ok {
				t.Fatalf("resource %s owned by shard %d and %d", k, prev, shardIdx)
			}
			seen[k] = shardIdx
		}
	}
	for _, r := range resources {
		key := fmt.Sprintf("%s/%s", r.ns, r.name)
		if _, ok := seen[key]; !ok {
			t.Fatalf("resource %s not owned by any shard", key)
		}
	}
}

func TestShardFilter_ShardIDWraps(t *testing.T) {
	s := NewShardFilter(5, 3)
	if s.ShardID != 2 {
		t.Fatalf("expected shard ID 2 (5 mod 3), got %d", s.ShardID)
	}
}

func TestShardFilter_ZeroTotalShards(t *testing.T) {
	s := NewShardFilter(0, 0)
	if s.TotalShards != 1 {
		t.Fatalf("TotalShards=0 should default to 1, got %d", s.TotalShards)
	}
	if !s.Owns("any", "thing") {
		t.Fatal("degenerate shard should own everything")
	}
}
