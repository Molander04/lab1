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

// Replica is a copy of a primary file kept on one of its owner's successors.
type Replica struct {
	File  File
	Owner NodeRef
}

// Ring owns membership and primary files for BOTH routing algorithms.
// Make copies before releasing mu. Never hold mu over a network call.
type Ring struct {
	Self        NodeRef // immutable after construction
	limit       int
	mu          sync.RWMutex
	predecessor *NodeRef
	successors  []NodeRef
	files       map[string]string  // basename -> text
	replicas    map[string]Replica // basename -> copy on a successor
}

func NewRing(self NodeRef, successorCount int) *Ring {
	return &Ring{
		Self:     self,
		limit:    successorCount,
		files:    make(map[string]string),
		replicas: make(map[string]Replica),
	}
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

func (r *Ring) Successors() []NodeRef {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return append([]NodeRef(nil), r.successors...)
}

func (r *Ring) replicaSnapshot() map[string]Replica {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make(map[string]Replica, len(r.replicas))
	for name, replica := range r.replicas {
		out[name] = replica
	}
	return out
}

var ErrTODO = errors.New("not implemented")

func Todo(task string) error { return fmt.Errorf("%s: %w", task, ErrTODO) }

func (r *Ring) Join(seed NodeRef, router Router) error {

	// TODO: router.FindOwner(r.Self.ID, seed), install the returned successor,
	// then let Stabilize and Notify integrate this peer. Leave predecessor unknown.

	if seed.Address == "" || seed.Address == r.Self.Address {
		r.Create()
		router.CreateTable()
		return nil
	}

	r.mu.Lock()
	r.predecessor = nil
	r.successors = r.selfListLocked()
	r.mu.Unlock()
	router.CreateTable()

	var peers Neighbors
	if err := Call(seed.Address, "Ring.Neighbors", Empty{}, &peers); err != nil {
		return err
	}
	_ = router.Observe(seed)
	for _, p := range peers.Successors {
		_ = router.Observe(p)
	}
	if peers.Predecessor != nil {
		_ = router.Observe(*peers.Predecessor)
	}

	succ, _, err := router.FindOwner(r.Self.ID, seed)
	if err != nil {
		return err
	}
	r.mu.Lock()
	r.successors[0] = succ
	r.mu.Unlock()
	_ = router.Observe(succ)
	return nil
}

func (r *Ring) Stabilize() error {
	// TODO: inspect the successor's predecessor via Ring.Neighbors, adopt a
	// closer live successor, refresh the bounded list, then send Ring.Notify.
	// If a successor is unreachable, try the next live entry.
	snap := r.Snapshot()
	var successor NodeRef
	var remote Neighbors

	// 1. find an alive successor
	for _, c := range snap.Successors {
		if c.Address == "" || c.Address == r.Self.Address {
			continue
		}
		var nb Neighbors
		if err := Call(c.Address, "Ring.Neighbors", Empty{}, &nb); err == nil {
			successor, remote = c, nb
			break
		}
	}

	// 2. all are self or all are dead: look at the own predecessor
	if successor.Address == "" {
		successor = r.Self
		remote = snap
		if remote.Predecessor == nil {
			r.mu.Lock()
			r.successors = r.selfListLocked()
			r.mu.Unlock()
			return nil
		}
	}

	// 3. closer predecessor is better successor
	if p := remote.Predecessor; p != nil && p.Address != r.Self.Address &&
		betweenRing(p.ID, r.Self.ID, successor.ID, false) {
		var nb Neighbors
		if err := Call(p.Address, "Ring.Neighbors", Empty{}, &nb); err == nil {
			successor, remote = *p, nb
		}
	}

	// 4. bounded successor list，then notify the new successor
	list := []NodeRef{successor}
	for _, p := range remote.Successors {
		if p.Address == "" || p.Address == r.Self.Address || containsAddress(list, p.Address) {
			continue
		}
		list = append(list, p)
		if len(list) >= r.limit {
			break
		}
	}
	for len(list) < r.limit {
		list = append(list, r.Self)
	}
	r.mu.Lock()
	r.successors = list
	r.mu.Unlock()
	return Call(successor.Address, "Ring.Notify", r.Self, &Empty{})

}

func (r *Ring) Notify(candidate NodeRef) error {
	// TODO: accept a closer predecessor. On ownership change, arrange
	// transfer of newly owned keys via TransferKeys.
	r.mu.Lock()
	old := r.predecessor
	if old != nil && !betweenRing(candidate.ID, old.ID, r.Self.ID, false) {
		r.mu.Unlock()
		return nil
	}
	r.predecessor = &candidate
	r.mu.Unlock()

	previous := r.Self
	if old != nil {
		previous = *old
	}
	_ = r.TransferKeys(previous, candidate)
	_ = r.RepairReplicas()
	return nil

}

func (r *Ring) CheckPredecessor() error {
	// TODO: ping the saved predecessor and clear it if it is still the failed peer.
	p := r.Predecessor()
	if p == nil || p.Address == r.Self.Address {
		return nil
	}
	var nb Neighbors
	if err := Call(p.Address, "Ring.Neighbors", Empty{}, &nb); err != nil {
		r.mu.Lock()
		if r.predecessor != nil && r.predecessor.Address == p.Address {
			r.predecessor = nil
		}
		r.mu.Unlock()
	}
	return nil

}

func (r *Ring) TransferKeys(oldPredecessor, newPredecessor NodeRef) error {
	// TODO: move keys in the handed-off interval. Remove only acknowledged copies.
	if newPredecessor.Address == "" || newPredecessor.Address == r.Self.Address {
		return nil
	}
	if !betweenRing(newPredecessor.ID, oldPredecessor.ID, r.Self.ID, false) {
		return nil
	}
	for name, contents := range r.fileSnapshot() {
		if !betweenRing(Hash(name), oldPredecessor.ID, newPredecessor.ID, true) {
			continue
		}
		file := File{Name: name, Contents: contents}
		if err := Call(newPredecessor.Address, "Ring.Put", file, &Empty{}); err != nil {
			continue // ignore failed transfer, retry next Stabilize
		}
		r.mu.Lock()
		delete(r.files, name)
		r.mu.Unlock()
	}
	return nil

}

func (r *Ring) Replicate(file File) error {
	// Bonus: copy this primary to distinct live successors after a write.
	replica := Replica{File: file, Owner: r.Self}
	seen := make(map[string]bool)
	for _, s := range r.Successors() {
		if s.Address == "" || s.Address == r.Self.Address || seen[s.Address] {
			continue
		}
		seen[s.Address] = true
		_ = Call(s.Address, "Ring.PutReplica", replica, &Empty{})
	}
	return nil

}

func (r *Ring) FindReplica(name string) (File, error) {
	seen := make(map[string]bool)
	queue := append([]NodeRef{r.Self}, r.Successors()...)
	if p := r.Predecessor(); p != nil {
		queue = append(queue, *p)
	}
	for len(queue) > 0 && len(seen) < 4*Bits {
		cur := queue[0]
		queue = queue[1:]
		if cur.Address == "" || seen[cur.Address] {
			continue
		}
		seen[cur.Address] = true
		if cur.Address == r.Self.Address {
			r.mu.RLock()
			contents, primary := r.files[name]
			replica, hasReplica := r.replicas[name]
			r.mu.RUnlock()
			if primary {
				return File{Name: name, Contents: contents}, nil
			}
			if hasReplica {
				return replica.File, nil
			}
			continue
		}
		var file File
		if err := Call(cur.Address, "Ring.GetReplica", name, &file); err == nil {
			return file, nil
		}
		var nb Neighbors
		if err := Call(cur.Address, "Ring.Neighbors", Empty{}, &nb); err == nil {
			queue = append(queue, nb.Successors...)
			if nb.Predecessor != nil {
				queue = append(queue, *nb.Predecessor)
			}
		}
	}
	return File{}, fmt.Errorf("file %q not found on any reachable node", name)
}

func (r *Ring) RepairReplicas() error {
	// Bonus: after stabilization/failure, promote and replenish replica copies.
	snap := r.Snapshot()
	for name, replica := range r.replicaSnapshot() {
		if snap.Predecessor != nil &&
			!betweenRing(Hash(name), snap.Predecessor.ID, r.Self.ID, true) {
			continue
		}
		r.mu.Lock()
		if _, ok := r.files[name]; !ok {
			r.files[name] = replica.File.Contents
		}
		delete(r.replicas, name)
		r.mu.Unlock()
		_ = r.Replicate(replica.File)
	}
	for name, contents := range r.fileSnapshot() {
		_ = r.Replicate(File{Name: name, Contents: contents})
	}
	return nil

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

func betweenRing(value, start, end ID, inclusiveEnd bool) bool {
	ok, err := Between(value, start, end, inclusiveEnd)
	return err == nil && ok
}

func (r *Ring) selfListLocked() []NodeRef {
	list := make([]NodeRef, r.limit)
	for i := range list {
		list[i] = r.Self
	}
	return list
}

func (r *Ring) Predecessor() *NodeRef {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.predecessor == nil {
		return nil
	}
	p := *r.predecessor
	return &p
}

func (r *Ring) fileSnapshot() map[string]string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make(map[string]string, len(r.files))
	for name, contents := range r.files {
		out[name] = contents
	}
	return out
}

func containsAddress(nodes []NodeRef, address string) bool {
	for _, n := range nodes {
		if n.Address == address {
			return true
		}
	}
	return false
}
