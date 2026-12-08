package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"strings"
	"time"

	"ass3/chord"
	"ass3/kademlia"
)

type app struct {
	ring    *chord.Ring
	router  chord.Router
	metrics bool
}

func (a *app) command(line string, out io.Writer) error {
	line = strings.TrimSpace(line)
	if line == "" {
		return nil
	}
	command, arg, _ := strings.Cut(line, " ")
	arg = strings.TrimSpace(arg)
	switch command {
	case "PrintState":
		if arg != "" {
			return fmt.Errorf("usage: PrintState")
		}
		n := a.ring.Snapshot()
		fmt.Fprintln(out, "self", n.Self, "files", a.ring.Filenames())
		fmt.Fprintln(out, "predecessor", n.Predecessor)
		for i, p := range n.Successors {
			if i == 0 || p != n.Successors[i-1] {
				fmt.Fprintf(out, "successor[%d] %s\n", i, p)
			}
		}
		for _, row := range a.router.Table() {
			fmt.Fprintln(out, row)
		}
		return nil
	case "StoreFile", "Lookup":
		if arg == "" {
			return fmt.Errorf("%s needs a file argument", command)
		}
		name := arg
		var data []byte
		if command == "StoreFile" {
			var err error
			data, err = os.ReadFile(arg)
			if err != nil {
				return err
			}
			name = filepath.Base(arg)
		}
		start := time.Now()
		owner, stats, err := a.router.FindOwner(chord.Hash(name), a.ring.Self)
		if a.metrics {
			fmt.Fprintf(out, "route key=%q elapsed=%s rounds=%d rpcs=%d ring_steps=%d success=%t\n", name, time.Since(start), stats.Rounds, stats.RPCs, stats.RingSteps, err == nil)
		}
		if err != nil {
			return err
		}
		if command == "StoreFile" {
			err = chord.Call(owner.Address, "Ring.Put", chord.File{Name: name, Contents: string(data)}, &chord.Empty{})
			if err == nil {
				fmt.Fprintln(out, "stored", name, "at", owner)
			}
			return err
		}
		var file chord.File
		if err := chord.Call(owner.Address, "Ring.Get", name, &file); err != nil {
			file, err = a.ring.FindReplica(name)
			if err != nil {
			return err
	}
		}
		fmt.Fprintln(out, owner)
		fmt.Fprintln(out, file.Contents)
		return nil
	default:
		return fmt.Errorf("commands: Lookup <name>, StoreFile <path>, PrintState")
	}
}

func periodic(ctx context.Context, interval time.Duration, task func() error) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := task(); err != nil && !errors.Is(err, chord.ErrTODO) {
				log.Print(err)
			}
		}
	}
}

func run(c config, in io.Reader, out io.Writer) error {
	r := chord.NewRing(c.self, c.successors)
	a := app{ring: r, metrics: c.metrics}
	server := rpc.NewServer()
	var err error
	if c.mode == "kademlia" {
		n := kademlia.NewNode(r, 20, 3)
		a.router = n
		err = server.RegisterName("Kademlia", &kademlia.RoutingRPC{Node: n})
	} else {
		n := chord.NewNode(r)
		a.router = n
		err = server.RegisterName("Chord", &chord.RoutingRPC{Node: n})
	}
	if err != nil {
		return err
	}
	if err := server.RegisterName("Ring", &chord.Service{Ring: r, Router: a.router}); err != nil {
		return err
	}
	if c.seed == "" {
		r.Create()
		a.router.CreateTable()
	}
	ln, err := net.Listen("tcp", r.Self.Address)
	if err != nil {
		return err
	}
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go server.ServeConn(conn)
		}
	}()
	if c.seed != "" {
		var peers chord.Neighbors
		if err := chord.Call(c.seed, "Ring.Neighbors", chord.Empty{}, &peers); err != nil {
			return fmt.Errorf("contact seed %s: %w", c.seed, err)
		}
		if err := r.Join(peers.Self, a.router); err != nil {
			if !errors.Is(err, chord.ErrTODO) {
				return err
			}
			fmt.Fprintf(out, "seed %s reachable; join pending: %v\n", peers.Self, err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go periodic(ctx, c.stabilize, r.Stabilize)
	go periodic(ctx, c.refresh, a.router.Refresh)
	go periodic(ctx, c.check, r.CheckPredecessor)
	fmt.Fprintln(out, c.mode, r.Self, "ready for commands: StoreFile <path>, Lookup <name>, PrintState")
	scanner := bufio.NewScanner(in)
	for scanner.Scan() {
		if err := a.command(scanner.Text(), out); err != nil {
			fmt.Fprintln(out, "error:", err)
		}
	}
	return scanner.Err()
}

func main() {
	c, err := parse(os.Args[1:], os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err == nil {
		err = run(c, os.Stdin, os.Stdout)
	}
	if err != nil {
		log.Fatal(err)
	}
}
