package controller

import (
	"hash/fnv"
)

// ShardFilter assigns resources to shards using consistent hashing on the
// resource's namespace/name key.  When running multiple operator replicas each
// replica is given a distinct ShardID (0-based) and the same TotalShards
// count, so every event is processed by exactly one replica.
type ShardFilter struct {
	ShardID     uint32
	TotalShards uint32
}

// NewShardFilter creates a filter. TotalShards < 2 disables sharding (all
// events are owned).
func NewShardFilter(shardID, totalShards uint32) *ShardFilter {
	if totalShards < 2 {
		return &ShardFilter{ShardID: 0, TotalShards: 1}
	}
	return &ShardFilter{
		ShardID:     shardID % totalShards,
		TotalShards: totalShards,
	}
}

// Owns returns true when the resource identified by namespace/name hashes to
// this shard.  When TotalShards <= 1 (sharding disabled) it always returns
// true.
func (s *ShardFilter) Owns(namespace, name string) bool {
	if s == nil || s.TotalShards <= 1 {
		return true
	}
	h := fnv.New32a()
	// errors from hash.Write on in-memory data are always nil
	_, _ = h.Write([]byte(namespace))
	_, _ = h.Write([]byte("/"))
	_, _ = h.Write([]byte(name))
	return h.Sum32()%s.TotalShards == s.ShardID
}
