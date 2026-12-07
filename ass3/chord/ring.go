// Package chord contains ring membership, storage and the original finger router.
package chord

import (
	"crypto/sha1"
	"errors"
	"fmt"
	"sort"
	"sync"
)

// ID has value semantics, so IDs can also be used as map keys.
type ID [sha1.Size]byte

const Bits = sha1.Size * 8

func Hash(s string) ID       { return sha1.Sum([]byte(s)) }
func (id ID) String() string { return fmt.Sprintf("%x", id[:]) }

type NodeRef struct {
	Address string // net.JoinHostPort(ip, port)
	ID      ID
}

func (n NodeRef) String() string { return fmt.Sprintf("%s %s", n.ID, n.Address) }

type Neighbors struct {
	Self        NodeRef
	Predecessor *NodeRef
	Successors  []NodeRef
}

// Ring owns membership and primary files for BOTH routing algorithms.
// Make copies before releasing mu. Never hold mu over a network call.
type Ring struct {
	Self        NodeRef // immutable after construction
	limit       int
	mu          sync.RWMutex
	predecessor *NodeRef
	successors  []NodeRef
	files       map[string]string // basename -> text
}

func NewRing(self NodeRef, successorCount int) *Ring {
	return &Ring{Self: self, limit: successorCount, files: make(map[string]string)}
}

func (r *Ring) Create() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.predecessor = nil
	r.successors = make([]NodeRef, r.limit)
	for i := range r.successors {
		r.successors[i] = r.Self
	}
}

func (r *Ring) Snapshot() Neighbors {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n := Neighbors{Self: r.Self, Successors: append([]NodeRef(nil), r.successors...)}
	if r.predecessor != nil {
		p := *r.predecessor
		n.Predecessor = &p
	}
	return n
}

var ErrTODO = errors.New("not implemented")

func Todo(task string) error { return fmt.Errorf("%s: %w", task, ErrTODO) }

func (r *Ring) Join(seed NodeRef, router Router) error {
	// TODO: router.FindOwner(r.Self.ID, seed), install the returned successor,
	// then let Stabilize and Notify integrate this peer. Leave predecessor unknown.
	return Todo("Ring.Join")
}

func (r *Ring) Stabilize() error {
	// TODO: inspect the successor's predecessor via Ring.Neighbors, adopt a
	// closer live successor, refresh the bounded list, then send Ring.Notify.
	// If a successor is unreachable, try the next live entry.
	return Todo("Ring.Stabilize")
}

func (r *Ring) Notify(candidate NodeRef) error {
	// TODO: accept a closer predecessor. On ownership change, arrange
	// transfer of newly owned keys via TransferKeys.
	return Todo("Ring.Notify")
}

func (r *Ring) CheckPredecessor() error {
	// TODO: ping the saved predecessor and clear it if it is still the failed peer.
	return Todo("Ring.CheckPredecessor")
}

func (r *Ring) TransferKeys(oldPredecessor, newPredecessor NodeRef) error {
	// TODO: move keys in the handed-off interval. Remove only acknowledged copies.
	return Todo("Ring.TransferKeys")
}

func (r *Ring) Replicate(file File) error {
	// Bonus: copy this primary to distinct live successors after a write.
	return Todo("Ring.Replicate")
}

func (r *Ring) RepairReplicas() error {
	// Bonus: after stabilization/failure, promote and replenish replica copies.
	return Todo("Ring.RepairReplicas")
}

func (r *Ring) Filenames() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.files))
	for name := range r.files {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
