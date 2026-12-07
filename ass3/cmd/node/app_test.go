package main

import (
	"bytes"
	"io"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"ass3/chord"
	"ass3/kademlia"
)

func TestFlags(t *testing.T) {
	args := strings.Fields("-a 127.0.0.1 -p 4170 --ts 1 --tff 60000 --tcp 1000 -r 32")
	c, err := parse(args, io.Discard)
	if err != nil || c.self.ID != chord.Hash("127.0.0.1:4170") {
		t.Fatalf("default ID: %v, %v", c.self, err)
	}
	for _, bad := range []string{"--ja 127.0.0.1", "--jp 0", "-p 65536", "--ts 0", "--tff 60001", "--tcp -1", "-r 33", "-i -1", "-mode unknown"} {
		if _, err := parse(append(args, strings.Fields(bad)...), io.Discard); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	c, err = parse(append(args, strings.Fields("--ja 127.0.0.2 --jp 4170 -i 0xff")...), io.Discard)
	if err != nil || c.self.ID[19] != 255 || c.seed != "127.0.0.2:4170" {
		t.Fatalf("override/join flags: %+v %v", c, err)
	}
}

func TestCreateAndPrintState(t *testing.T) {
	for _, mode := range []string{"chord", "kademlia"} {
		t.Run(mode, func(t *testing.T) {
			c, err := parse(strings.Fields("-a 127.0.0.1 -p 4170 --ts 1000 --tff 300 --tcp 1000 -r 4 -mode "+mode), io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			c.self.Address = "127.0.0.1:0" // allocate an ephemeral listener for this CLI test
			var out bytes.Buffer
			if err := run(c, strings.NewReader("PrintState\n"), &out); err != nil {
				t.Fatal(err)
			}
			table := "finger[1]"
			if mode == "kademlia" {
				table = "buckets empty"
			}
			for _, want := range []string{"self " + c.self.String(), "successor[0] " + c.self.String(), table} {
				if !strings.Contains(out.String(), want) {
					t.Errorf("missing %q in %s", want, out.String())
				}
			}
		})
	}
}

// Return a known owner so this test exercises actual file RPCs independently
// of the student's lookup algorithm.
type knownOwner struct {
	chord.Router
	peer chord.NodeRef
	key  chord.ID
}

func (r *knownOwner) FindOwner(key chord.ID, start chord.NodeRef) (chord.NodeRef, chord.LookupStats, error) {
	r.key = key
	return r.peer, chord.LookupStats{}, nil
}

func TestFileCommandsUseSameKeyAndRemoteOwner(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	peer := chord.NodeRef{Address: ln.Addr().String(), ID: chord.Hash("owner")}
	ownerRing := chord.NewRing(peer, 1)
	server := rpc.NewServer()
	if err := server.RegisterName("Ring", &chord.Service{Ring: ownerRing, Router: chord.NewNode(ownerRing)}); err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go server.ServeConn(c)
		}
	}()
	clientRing := chord.NewRing(chord.NodeRef{Address: "client"}, 1)
	route := &knownOwner{Router: kademlia.NewNode(clientRing, 20, 3), peer: peer}
	a := app{ring: clientRing, router: route}
	path := filepath.Join(t.TempDir(), "Hello world.txt")
	if err := os.WriteFile(path, []byte("sample contents"), 0600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	for _, command := range []string{"StoreFile " + path, "Lookup Hello world.txt"} {
		if err := a.command(command, &out); err != nil {
			t.Fatal(err)
		}
		if route.key != chord.Hash("Hello world.txt") {
			t.Fatalf("%s hashed the wrong name", command)
		}
	}
	if !strings.Contains(out.String(), peer.String()+"\nsample contents") {
		t.Fatal(out.String())
	}
	if len(clientRing.Filenames()) != 0 || len(ownerRing.Filenames()) != 1 {
		t.Fatal("file stored on wrong node")
	}
}
