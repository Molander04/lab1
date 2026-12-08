// Package kademlia implements the bonus router on top of Chord membership and storage.
package kademlia

import (
	"bytes"
	"errors"
	"fmt"
	"math/bits"
	"math/rand"
	"sort"
	"sync"
	"time"

	"ass3/chord"
)

// maxWalk bounds the final ring walk if neighbor pointers are badly broken.
const maxWalk = 1024

// Peers run from least recently seen to most recently seen.
type Bucket struct{ Peers []chord.NodeRef }

type Node struct {
	*chord.Ring
	K, Alpha  int // bucket capacity and maximum concurrent lookup probes
	mu        sync.RWMutex
	buckets   [chord.Bits]Bucket
	refreshed [chord.Bits]time.Time // last lookup in each bucket's range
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

// BucketIndex returns i such that 2^i <= distance < 2^(i+1).
func BucketIndex(self, peer chord.ID) (int, error) {
	d := Distance(self, peer)
	for i, b := range d { // IDs are big-endian
		if b != 0 {
			return (len(d)-1-i)*8 + bits.Len8(b) - 1, nil
		}
	}
	return 0, errors.New("zero distance has no bucket")
}

// closer reports whether a is strictly closer to target than b (XOR metric).
func closer(a, b, target chord.ID) bool {
	da, db := Distance(a, target), Distance(b, target)
	return bytes.Compare(da[:], db[:]) < 0
}

// ping checks that the expected node still answers at its address.
func ping(peer chord.NodeRef) bool {
	var reply chord.Neighbors
	err := chord.Call(peer.Address, "Ring.Neighbors", chord.Empty{}, &reply)
	return err == nil && reply.Self.ID == peer.ID
}

func indexOf(peers []chord.NodeRef, id chord.ID) int {
	for i, p := range peers {
		if p.ID == id {
			return i
		}
	}
	return -1
}

// insert adds or refreshes peer without network I/O. If its bucket is full,
// it changes nothing and returns the least recently seen contact.
func (n *Node) insert(peer chord.NodeRef) (oldest chord.NodeRef, full bool) {
	index, err := BucketIndex(n.Self.ID, peer.ID)
	if err != nil || peer.Address == "" || peer.Address == n.Self.Address {
		return chord.NodeRef{}, false // self or unusable contact
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	b := &n.buckets[index]
	if i := indexOf(b.Peers, peer.ID); i >= 0 {
		b.Peers = append(b.Peers[:i], b.Peers[i+1:]...)
	} else if len(b.Peers) >= n.K {
		if len(b.Peers) == 0 { // K <= 0
			return chord.NodeRef{}, false
		}
		return b.Peers[0], true
	}
	b.Peers = append(b.Peers, peer)
	return chord.NodeRef{}, false
}

// forget removes a contact that failed to answer.
func (n *Node) forget(peer chord.NodeRef) {
	index, err := BucketIndex(n.Self.ID, peer.ID)
	if err != nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	b := &n.buckets[index]
	if i := indexOf(b.Peers, peer.ID); i >= 0 && b.Peers[i] == peer {
		b.Peers = append(b.Peers[:i], b.Peers[i+1:]...)
	}
}

// replace keeps oldest if it is alive, and otherwise gives its place to peer.
// It must be called without mu held.
func (n *Node) replace(oldest, peer chord.NodeRef) {
	if ping(oldest) {
		n.insert(oldest) // move to most recently seen; drop the newcomer
		return
	}
	n.forget(oldest)
	n.insert(peer) // does nothing if someone else filled the space
}

func (n *Node) Observe(peer chord.NodeRef) error {
	if oldest, full := n.insert(peer); full {
		n.replace(oldest, peer)
	}
	return nil
}

// closest returns up to K known contacts, nearest to target first.
func (n *Node) closest(target chord.ID) []chord.NodeRef {
	n.mu.RLock()
	var peers []chord.NodeRef
	for _, b := range n.buckets {
		peers = append(peers, b.Peers...)
	}
	n.mu.RUnlock()
	sort.Slice(peers, func(i, j int) bool { return closer(peers[i].ID, peers[j].ID, target) })
	if len(peers) > n.K && n.K >= 0 {
		peers = peers[:n.K]
	}
	return peers
}

// staleTarget picks the least recently refreshed bucket, from the closest
// occupied one outward, and returns a random ID in its range.
func (n *Node) staleTarget() (chord.ID, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	first := -1
	for i := range n.buckets {
		if len(n.buckets[i].Peers) > 0 {
			first = i
			break
		}
	}
	if first < 0 {
		return chord.ID{}, false
	}
	stale := first
	for i := first + 1; i < chord.Bits; i++ {
		if n.refreshed[i].Before(n.refreshed[stale]) {
			stale = i
		}
	}
	n.refreshed[stale] = time.Now()

	// Build a random distance whose highest set bit is stale.
	var d chord.ID
	pos := len(d) - 1 - stale/8
	high := 1 << (stale % 8)
	d[pos] = byte(high | rand.Intn(high))
	for i := pos + 1; i < len(d); i++ {
		d[i] = byte(rand.Intn(256))
	}
	return Distance(n.Self.ID, d), true
}

func (n *Node) Refresh() error {
	var stats chord.LookupStats
	target, ok := n.staleTarget()
	start := n.Self
	if !ok {
		// Empty table: bootstrap again from the ring successor, if there is one.
		s := n.Snapshot().Successors
		if len(s) == 0 || s[0].ID == n.Self.ID {
			return nil
		}
		target, start = n.Self.ID, s[0]
	}
	_, err := n.FindClosest(target, start, &stats)
	return err
}

type Query struct {
	Sender chord.NodeRef
	Target chord.ID
}
type RoutingRPC struct{ Node *Node }

// FindNode answers from the local table. Contacts that fail are removed by
// lookups and evictions, so they are not all pinged on every request.
func (s *RoutingRPC) FindNode(q Query, reply *[]chord.NodeRef) error {
	n := s.Node
	if oldest, full := n.insert(q.Sender); full {
		// Ping in the background so it cannot time out the caller's RPC.
		go n.replace(oldest, q.Sender)
	}
	contacts := n.closest(q.Target)
	if i := indexOf(contacts, q.Sender.ID); i >= 0 {
		contacts = append(contacts[:i], contacts[i+1:]...)
	}
	*reply = contacts
	return nil
}

type candidate struct {
	peer            chord.NodeRef
	queried, failed bool
}

func (n *Node) FindClosest(key chord.ID, start chord.NodeRef, stats *chord.LookupStats) (chord.NodeRef, error) {
	if index, err := BucketIndex(n.Self.ID, key); err == nil {
		n.mu.Lock()
		n.refreshed[index] = time.Now()
		n.mu.Unlock()
	}

	var shortlist []*candidate
	seen := make(map[chord.ID]bool)
	add := func(p chord.NodeRef) {
		if p.Address == "" || p.Address == n.Self.Address || p.ID == n.Self.ID || seen[p.ID] {
			return
		}
		seen[p.ID] = true
		shortlist = append(shortlist, &candidate{peer: p})
	}
	// Self is a possible result only once it belongs to a ring. This stops a
	// joining node from finding itself when it looks up its own ID.
	if len(n.Snapshot().Successors) > 0 {
		shortlist = append(shortlist, &candidate{peer: n.Self, queried: true})
	}
	add(start)
	for _, p := range n.closest(key) {
		add(p)
	}

	type result struct {
		from     *candidate
		contacts []chord.NodeRef
		err      error
	}
	alpha := n.Alpha
	if alpha < 1 {
		alpha = 1
	}
	var lastErr error
	for {
		sort.Slice(shortlist, func(i, j int) bool {
			return closer(shortlist[i].peer.ID, shortlist[j].peer.ID, key)
		})
		// Probe up to alpha unqueried peers among the K closest reachable.
		var batch []*candidate
		reachable := 0
		for _, c := range shortlist {
			if c.failed {
				continue
			}
			if !c.queried && len(batch) < alpha {
				batch = append(batch, c)
			}
			if reachable++; reachable >= n.K {
				break
			}
		}
		if len(batch) == 0 {
			break
		}
		stats.Rounds++
		stats.RPCs += len(batch)
		results := make(chan result, len(batch))
		for _, c := range batch {
			go func(c *candidate, address string) {
				var contacts []chord.NodeRef
				err := chord.Call(address, "Kademlia.FindNode", Query{Sender: n.Self, Target: key}, &contacts)
				results <- result{c, contacts, err}
			}(c, c.peer.Address)
		}
		// Only this goroutine touches the shortlist and stats.
		for range batch {
			res := <-results
			res.from.queried = true
			if res.err != nil {
				res.from.failed = true
				lastErr = res.err
				n.forget(res.from.peer)
				continue
			}
			if err := n.Observe(res.from.peer); err != nil {
				return chord.NodeRef{}, err
			}
			for _, p := range res.contacts {
				add(p)
			}
		}
	}

	for _, c := range shortlist { // already sorted
		if c.queried && !c.failed {
			return c.peer, nil
		}
	}
	return chord.NodeRef{}, fmt.Errorf("no reachable contact for %s: %v", key, lastErr)
}

// neighbors reads a node's ring state, locally when peer is this node.
func (n *Node) neighbors(peer chord.NodeRef, stats *chord.LookupStats) (chord.Neighbors, error) {
	if peer.Address == n.Self.Address {
		return n.Snapshot(), nil
	}
	var reply chord.Neighbors
	stats.RPCs++
	if err := chord.Call(peer.Address, "Ring.Neighbors", chord.Empty{}, &reply); err != nil {
		n.forget(peer)
		return reply, err
	}
	return reply, nil
}

// clockwise returns (to - from) mod 2^160.
func clockwise(from, to chord.ID) chord.ID {
	var d chord.ID
	borrow := 0
	for i := len(d) - 1; i >= 0; i-- {
		v := int(to[i]) - int(from[i]) - borrow
		borrow = 0
		if v < 0 {
			v, borrow = v+256, 1
		}
		d[i] = byte(v)
	}
	return d
}

// WalkToOwner follows ring pointers from near, in whichever direction is
// shorter, until it reaches the successor of key.
func (n *Node) WalkToOwner(key chord.ID, near chord.NodeRef, stats *chord.LookupStats) (chord.NodeRef, error) {
	var none chord.NodeRef

	// If near is dead or has not joined yet, start from this node's own view.
	starts := append([]chord.NodeRef{near, n.Self}, n.Snapshot().Successors...)
	var current chord.Neighbors
	found := false
	for _, p := range starts {
		state, err := n.neighbors(p, stats)
		if err == nil && len(state.Successors) > 0 {
			current, found = state, true
			break
		}
	}
	if !found {
		return none, fmt.Errorf("no live ring member to start the walk for %s", key)
	}

	visited := map[chord.ID]bool{current.Self.ID: true}
	forwardOnly := false // once we go forward, never turn back

	for step := 0; step < maxWalk; step++ {
		self, pred := current.Self, current.Predecessor
		if key == self.ID {
			return self, nil
		}
		if pred != nil && pred.ID != self.ID {
			owns, err := chord.Between(key, pred.ID, self.ID, true)
			if err != nil {
				return none, err
			}
			if owns {
				return self, nil
			}
		}

		// Successor candidates, in ring order, without self-references.
		var successors []chord.NodeRef
		for _, s := range current.Successors {
			if s.ID != self.ID && indexOf(successors, s.ID) < 0 {
				successors = append(successors, s)
			}
		}
		if len(successors) == 0 {
			if pred == nil || pred.ID == self.ID {
				return self, nil // singleton ring
			}
			// Two-node ring before stabilization: pred is also the successor.
			successors = []chord.NodeRef{*pred}
		}

		var next chord.Neighbors
		moved := false

		// Step backward if that is the shorter way round.
		back, ahead := clockwise(key, self.ID), clockwise(self.ID, key)
		if !forwardOnly && pred != nil && pred.ID != self.ID && bytes.Compare(back[:], ahead[:]) < 0 {
			between, err := chord.Between(key, self.ID, successors[0].ID, true)
			if err != nil {
				return none, err
			}
			if !between {
				state, err := n.neighbors(*pred, stats)
				if err == nil && len(state.Successors) > 0 {
					next, moved = state, true
				}
			}
		}

		if !moved {
			if !forwardOnly {
				// Also covers an unknown or dead predecessor: going the long
				// way may revisit nodes seen while walking backward.
				forwardOnly = true
				visited = map[chord.ID]bool{self.ID: true}
			}
			var lastErr error
			for _, s := range successors {
				state, err := n.neighbors(s, stats)
				if err != nil || len(state.Successors) == 0 {
					lastErr = err
					continue
				}
				owns, err := chord.Between(key, self.ID, s.ID, true)
				if err != nil {
					return none, err
				}
				if owns {
					// A newer node may sit between self and s and own the key.
					if p := state.Predecessor; p != nil && p.ID != self.ID && p.ID != s.ID {
						inside, err := chord.Between(p.ID, self.ID, s.ID, false)
						if err != nil {
							return none, err
						}
						covers, err := chord.Between(key, self.ID, p.ID, true)
						if err != nil {
							return none, err
						}
						if inside && covers {
							newer, err := n.neighbors(*p, stats)
							if err == nil && len(newer.Successors) > 0 {
								stats.RingSteps++
								return newer.Self, nil
							}
						}
					}
					stats.RingSteps++
					return state.Self, nil
				}
				next, moved = state, true
				break
			}
			if !moved {
				return none, fmt.Errorf("no live successor of %s: %v", self, lastErr)
			}
		}

		stats.RingSteps++
		if visited[next.Self.ID] {
			return none, fmt.Errorf("ring walk cycle at %s looking for %s", next.Self, key)
		}
		visited[next.Self.ID] = true
		current = next
	}
	return none, fmt.Errorf("ring walk for %s exceeded %d steps", key, maxWalk)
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
