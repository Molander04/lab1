package chord

import (
	"bytes"
	"errors"
	"fmt"
	"math/big"
	"sync"
)

// lookup counters
type LookupStats struct {
	Rounds    int
	RPCs      int
	RingSteps int
}

// what every router must do
type Router interface {
	CreateTable()
	Observe(NodeRef) error
	FindOwner(key ID, start NodeRef) (NodeRef, LookupStats, error)
	Refresh() error
	Table() []string
}

// chord node with finger table
type Node struct {
	*Ring
	mu      sync.RWMutex
	fingers [Bits + 1]NodeRef
}

// max hops for one lookup
const maxSteps = 64

// 2^160
var ringSize = new(big.Int).Lsh(big.NewInt(1), Bits)

// new chord node
func NewNode(r *Ring) *Node { return &Node{Ring: r} }

// all fingers point to self
func (n *Node) CreateTable() {
	n.mu.Lock()
	defer n.mu.Unlock()
	for i := 1; i <= Bits; i++ {
		n.fingers[i] = n.Self
	}
}

func (n *Node) Observe(NodeRef) error { return nil }

// periodic refresh
func (n *Node) Refresh() error { return n.FixFingers() }

// update finger table
func (n *Node) FixFingers() error {
	var last NodeRef
	for i := 1; i <= Bits; i++ {
		start, err := FingerStart(n.Self.ID, i)
		if err != nil {
			return err
		}
		// reuse last answer if it still covers this start
		if last.Address != "" && betweenRing(start, n.Self.ID, last.ID, true) {
			n.setFinger(i, last)
			continue
		}
		owner, _, err := n.FindOwner(start, n.Self)
		if err != nil {
			return err
		}
		n.setFinger(i, owner)
		last = owner
	}
	return nil
}

// set one finger
func (n *Node) setFinger(i int, node NodeRef) {
	n.mu.Lock()
	n.fingers[i] = node
	n.mu.Unlock()
}

// (id + 2^(index-1)) mod 2^160
func FingerStart(id ID, index int) (ID, error) {
	if index < 1 || index > Bits {
		return ID{}, fmt.Errorf("finger index %d out of range", index)
	}
	sum := new(big.Int).SetBytes(id[:])
	sum.Add(sum, new(big.Int).Lsh(big.NewInt(1), uint(index-1)))
	sum.Mod(sum, ringSize)
	var out ID
	sum.FillBytes(out[:])
	return out, nil
}

// is value inside (start, end) or (start, end] on the ring
func Between(value, start, end ID, inclusiveEnd bool) (bool, error) {
	// exactly on the end
	if value == end {
		return inclusiveEnd, nil
	}
	s := bytes.Compare(start[:], end[:])
	vs := bytes.Compare(value[:], start[:])
	ve := bytes.Compare(value[:], end[:])
	if s < 0 {
		// normal range
		return vs > 0 && ve < 0, nil
	}
	// range wraps past zero
	return vs > 0 || ve < 0, nil
}

// one lookup step answer
type Step struct {
	Found bool
	Next  NodeRef
}

// best known node before key
func (n *Node) ClosestPrecedingNode(key ID) (NodeRef, error) {
	return n.closestPreceding(key, n.Successors()), nil
}

// search fingers, then successor list
func (n *Node) closestPreceding(key ID, succs []NodeRef) NodeRef {
	n.mu.RLock()
	// biggest jump first
	for i := Bits; i >= 1; i-- {
		f := n.fingers[i]
		if f.Address != "" && f.Address != n.Self.Address && betweenRing(f.ID, n.Self.ID, key, false) {
			n.mu.RUnlock()
			return f
		}
	}
	n.mu.RUnlock()

	for i := len(succs) - 1; i >= 0; i-- {
		s := succs[i]
		if s.Address != "" && s.Address != n.Self.Address && betweenRing(s.ID, n.Self.ID, key, false) {
			return s
		}
	}
	// nothing better
	return n.Self
}

// first successor
func firstSuccessor(self NodeRef, succs []NodeRef) NodeRef {
	if len(succs) == 0 || succs[0].Address == "" {
		return self
	}
	return succs[0]
}

// one step: owner found, or next node to ask
func (n *Node) FindSuccessor(key ID, out *Step) error {
	succs := n.Successors()
	succ := firstSuccessor(n.Self, succs)
	// key is between me and my successor
	if betweenRing(key, n.Self.ID, succ.ID, true) {
		*out = Step{Found: true, Next: succ}
		return nil
	}
	next := n.closestPreceding(key, succs)
	// no closer node known
	if next.Address == n.Self.Address {
		*out = Step{Found: true, Next: succ}
		return nil
	}
	*out = Step{Found: false, Next: next}
	return nil
}

// full lookup: keep asking until owner found
func (n *Node) FindOwner(key ID, start NodeRef) (NodeRef, LookupStats, error) {
	var stats LookupStats
	current := start
	var previous NodeRef
	visited := map[string]bool{}
	dead := map[string]bool{}

	for stats.Rounds < maxSteps {
		stats.Rounds++
		var step Step
		var err error
		if current.Address == n.Self.Address {
			// local, no network
			err = n.FindSuccessor(key, &step)
		} else {
			stats.RPCs++
			err = Call(current.Address, "Chord.FindSuccessor", key, &step)
		}

		if err != nil {
			// node dead, go around it
			dead[current.Address] = true
			if previous.Address == "" {
				return NodeRef{}, stats, fmt.Errorf("lookup failed at %s: %w", current.Address, err)
			}
			next, done, err := n.walk(key, previous, dead, &stats)
			if err != nil || done {
				return next, stats, err
			}
			current = next
			continue
		}

		// owner found
		if step.Found {
			return step.Next, stats, nil
		}
		visited[current.Address] = true
		previous = current
		if dead[step.Next.Address] || visited[step.Next.Address] {
			// bad hint, walk instead
			next, done, err := n.walk(key, current, dead, &stats)
			if err != nil || done {
				return next, stats, err
			}
			current = next
			continue
		}
		current = step.Next
	}
	return NodeRef{}, stats, errors.New("lookup took too many steps")
}

// one step along the ring, done if that node owns key
func (n *Node) walk(key ID, from NodeRef, dead map[string]bool, stats *LookupStats) (NodeRef, bool, error) {
	next, err := n.liveSuccessor(from, dead, stats)
	if err != nil {
		return NodeRef{}, false, err
	}
	stats.RingSteps++
	return next, betweenRing(key, from.ID, next.ID, true), nil
}

// first live successor of a node
func (n *Node) liveSuccessor(of NodeRef, dead map[string]bool, stats *LookupStats) (NodeRef, error) {
	var nb Neighbors
	if of.Address == n.Self.Address {
		nb = n.Snapshot()
	} else {
		stats.RPCs++
		if err := Call(of.Address, "Ring.Neighbors", Empty{}, &nb); err != nil {
			return NodeRef{}, err
		}
	}
	for _, s := range nb.Successors {
		if s.Address == "" || dead[s.Address] {
			continue
		}
		if s.Address != n.Self.Address && s.Address != of.Address {
			// check it is alive
			var tmp Neighbors
			stats.RPCs++
			if err := Call(s.Address, "Ring.Neighbors", Empty{}, &tmp); err != nil {
				dead[s.Address] = true
				continue
			}
		}
		return s, nil
	}
	return NodeRef{}, errors.New("no live successor found")
}

// finger table for PrintState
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

// rpc wrapper
type RoutingRPC struct{ Node *Node }

// rpc: one lookup step
func (s *RoutingRPC) FindSuccessor(key ID, reply *Step) error {
	return s.Node.FindSuccessor(key, reply)
}
