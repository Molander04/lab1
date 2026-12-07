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
	return nil
}

func (s *Service) Get(name string, reply *File) error {
	r := s.Ring
	r.mu.RLock()
	defer r.mu.RUnlock()
	contents, ok := r.files[name]
	if !ok {
		return fmt.Errorf("file %q is missing", name)
	}
	*reply = File{name, contents}
	return nil
}
