// Package kademlia implements the bonus router on top of Chord membership and storage.
package kademlia

import (
	"fmt"
	"sync"

	"ass3/chord"
)

// Peers run from least recently seen to most recently seen.
type Bucket struct{ Peers []chord.NodeRef }

type Node struct {
	*chord.Ring
	K, Alpha int // bucket capacity and maximum concurrent lookup probes
	mu       sync.RWMutex
	buckets  [chord.Bits]Bucket
}

func NewNode(r *chord.Ring, k, alpha int) *Node { return &Node{Ring: r, K: k, Alpha: alpha} }
func (n *Node) CreateTable()                    {} // A new ring has no other contacts.

func Distance(a, b chord.ID) chord.ID {
	var d chord.ID
	for i := range d {
		d[i] = a[i] ^ b[i]
	}
	return d
}

func BucketIndex(self, peer chord.ID) (int, error) {
	// TODO: locate the highest set bit of Distance(self, peer).
	// A zero distance has no bucket.
	return 0, chord.Todo("Kademlia.BucketIndex")
}

func (n *Node) Observe(peer chord.NodeRef) error {
	// TODO: ignore self, use BucketIndex, refresh known contacts and probe the
	// oldest contact before replacing it in a full bucket.
	return chord.Todo("Kademlia.Observe")
}

func (n *Node) Refresh() error {
	// TODO: sample a target in a stale bucket's range and run FindClosest.
	return chord.Todo("Kademlia.Refresh")
}

type Query struct {
	Sender chord.NodeRef
	Target chord.ID
}
type RoutingRPC struct{ Node *Node }

func (s *RoutingRPC) FindNode(q Query, reply *[]chord.NodeRef) error {
	// TODO: Observe(q.Sender), then return up to K locally known live contacts
	// ordered by Distance(peer.ID, q.Target).
	return chord.Todo("Kademlia.FindNode")
}

func (n *Node) FindClosest(key chord.ID, start chord.NodeRef, stats *chord.LookupStats) (chord.NodeRef, error) {
	// TODO: seed a shortlist with start and local contacts. Issue up to Alpha
	// concurrent Kademlia.FindNode RPCs, merge replies, Observe live contacts,
	// and stop when the K closest reachable candidates have been queried.
	// Aggregate RPCs and Rounds in the coordinating goroutine.
	return chord.NodeRef{}, chord.Todo("Kademlia.FindClosest")
}

func (n *Node) WalkToOwner(key chord.ID, near chord.NodeRef, stats *chord.LookupStats) (chord.NodeRef, error) {
	// TODO: from near, call Ring.Neighbors and walk until key is in
	// (predecessor, current]. Handle singleton rings, wraparound and dead peers.
	// Detect cycles. Count each hop in RingSteps and each RPC in RPCs.
	return chord.NodeRef{}, chord.Todo("Kademlia.WalkToOwner")
}

func (n *Node) FindOwner(key chord.ID, start chord.NodeRef) (chord.NodeRef, chord.LookupStats, error) {
	var stats chord.LookupStats
	near, err := n.FindClosest(key, start, &stats)
	if err != nil {
		return chord.NodeRef{}, stats, err
	}
	owner, err := n.WalkToOwner(key, near, &stats)
	return owner, stats, err
}

func (n *Node) Table() []string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	var rows []string
	for i, b := range n.buckets {
		for _, peer := range b.Peers {
			rows = append(rows, fmt.Sprintf("bucket[%d] %s", i, peer))
		}
	}
	if len(rows) == 0 {
		return []string{"buckets empty"}
	}
	return rows
}
