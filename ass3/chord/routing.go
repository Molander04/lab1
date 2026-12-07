package chord

import (
	"fmt"
	"sync"
)

// Both protocols return the Chord successor as owner. Record measurements per
// lookup so concurrent maintenance lookups do not alter a command's counters.
type LookupStats struct {
	Rounds    int
	RPCs      int
	RingSteps int // final neighbor walk in the hybrid
}

type Router interface {
	CreateTable()
	Observe(NodeRef) error
	FindOwner(key ID, start NodeRef) (NodeRef, LookupStats, error)
	Refresh() error
	Table() []string
}

type Node struct {
	*Ring
	mu         sync.RWMutex      // protects fingers and nextFinger
	fingers    [Bits + 1]NodeRef // 1..160
	nextFinger int
}

func NewNode(r *Ring) *Node { return &Node{Ring: r, nextFinger: 1} }

func (n *Node) CreateTable() {
	n.mu.Lock()
	defer n.mu.Unlock()
	for i := 1; i <= Bits; i++ {
		n.fingers[i] = n.Self
	}
}

func (n *Node) Observe(NodeRef) error { return nil } // FixFingers maintains this table.
func (n *Node) Refresh() error        { return n.FixFingers() }

func (n *Node) FixFingers() error {
	// TODO: advance nextFinger, compute FingerStart and FindOwner from self,
	// then update that entry. Wrap back to entry 1.
	return Todo("Chord.FixFingers")
}

func FingerStart(id ID, index int) (ID, error) {
	// TODO: (id + 2^(index-1)) mod 2^160 for 1-based index.
	return ID{}, Todo("Chord.FingerStart")
}

func Between(value, start, end ID, inclusiveEnd bool) (bool, error) {
	// TODO: test the clockwise interval (start,end) or (start,end].
	// Cover wraparound, equal endpoints and exact endpoint hits.
	return false, Todo("Chord.Between")
}

type Step struct {
	Found bool
	Next  NodeRef
}

func (n *Node) ClosestPrecedingNode(key ID) (NodeRef, error) {
	// TODO: scan fingers from 160 down to 1 using Between. Fall back to the successor.
	return NodeRef{}, Todo("Chord.ClosestPrecedingNode")
}

func (n *Node) FindSuccessor(key ID, out *Step) error {
	// RPC Chord.FindSuccessor is ONE local step. Use Between to choose between
	// a final successor and a forwarding hint from ClosestPrecedingNode.
	return Todo("Chord.FindSuccessor")
}

func (n *Node) FindOwner(key ID, start NodeRef) (NodeRef, LookupStats, error) {
	// TODO: iterate Call(next.Address, "Chord.FindSuccessor", key, &step)
	// until step.Found. Bound hops, detect loops and report failed lookups.
	return NodeRef{}, LookupStats{}, Todo("Chord.FindOwner")
}

func (n *Node) Table() []string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	var rows []string
	for i := 1; i <= Bits; i++ {
		if i == 1 || n.fingers[i] != n.fingers[i-1] {
			rows = append(rows, fmt.Sprintf("finger[%d] %s", i, n.fingers[i]))
		}
	}
	return rows
}

// Expose only single-step routing to peers.
type RoutingRPC struct{ Node *Node }

func (s *RoutingRPC) FindSuccessor(key ID, reply *Step) error {
	return s.Node.FindSuccessor(key, reply)
}
