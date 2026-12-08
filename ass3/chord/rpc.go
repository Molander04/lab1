package chord

import (
	"fmt"
	"net"
	"net/rpc"
	"time"
)

type Empty struct{}
type File struct{ Name, Contents string }

func Call(address, method string, request, reply any) error {
	const timeout = 3 * time.Second
	conn, err := net.DialTimeout("tcp", address, timeout)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}
	client := rpc.NewClient(conn)
	defer client.Close()
	return client.Call(method, request, reply)
}

// Membership and file RPCs are shared by both variants.
type Service struct {
	Ring   *Ring
	Router Router
}

func (s *Service) Neighbors(_ Empty, reply *Neighbors) error {
	*reply = s.Ring.Snapshot()
	return nil
}

func (s *Service) Notify(peer NodeRef, _ *Empty) error {
	if err := s.Router.Observe(peer); err != nil {
		return err
	}
	return s.Ring.Notify(peer)
}

func (s *Service) Put(file File, _ *Empty) error {
	r := s.Ring
	r.mu.Lock()
	r.files[file.Name] = file.Contents
	r.mu.Unlock()
	// Bonus: call Replicate once primary and replica writes are distinguished.
	// Replication is best effort: a primary write must succeed even if a
	// successor is in the middle of joining or leaving.
	_ = r.Replicate(file)
	return nil
}

func (s *Service) Get(name string, reply *File) error {
	r := s.Ring
	r.mu.RLock()
	defer r.mu.RUnlock()
	if contents, ok := r.files[name]; ok {
		*reply = File{name, contents}
		return nil
	}
	if replica, ok := r.replicas[name]; ok {
		*reply = replica.File
		return nil
	}
	return fmt.Errorf("file %q is missing", name)
}


func (s *Service) PutReplica(replica Replica, _ *Empty) error {
	r := s.Ring
	if replica.Owner.Address == r.Self.Address {
		return nil
	}
	r.mu.Lock()
	r.replicas[replica.File.Name] = replica
	r.mu.Unlock()
	return nil
}

func (s *Service) GetReplica(name string, reply *File) error {
	r := s.Ring
	r.mu.RLock()
	defer r.mu.RUnlock()
	if replica, ok := r.replicas[name]; ok {
		*reply = replica.File
		return nil
	}
	if contents, ok := r.files[name]; ok {
		*reply = File{name, contents}
		return nil
	}
	return fmt.Errorf("no replica of %q", name)
}

