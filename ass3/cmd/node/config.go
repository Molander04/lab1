package main

import (
	"flag"
	"fmt"
	"io"
	"math/big"
	"net"
	"strconv"
	"strings"
	"time"

	"ass3/chord"
)

type config struct {
	self                      chord.NodeRef
	seed, mode                string
	stabilize, refresh, check time.Duration
	successors                int
	metrics                   bool
}

func parse(args []string, output io.Writer) (config, error) {
	var c config
	f := flag.NewFlagSet("node", flag.ContinueOnError)
	f.SetOutput(output)
	ip := f.String("a", "", "local and advertised IP")
	port := f.Int("p", 0, "listening port")
	ja := f.String("ja", "", "existing node IP")
	jp := f.Int("jp", 0, "existing node port")
	ts := f.Int("ts", 0, "stabilize interval in milliseconds")
	tff := f.Int("tff", 0, "finger or bucket refresh interval in milliseconds")
	tcp := f.Int("tcp", 0, "predecessor check interval in milliseconds")
	override := f.String("i", "", "160-bit ID in decimal or 0x-prefixed hex")
	f.IntVar(&c.successors, "r", 0, "successor list size (1..32)")
	f.StringVar(&c.mode, "mode", "chord", "chord or kademlia")
	f.BoolVar(&c.metrics, "metrics", false, "print routing measurements per CLI lookup")
	if err := f.Parse(args); err != nil {
		return c, err
	}
	if f.NArg() != 0 {
		return c, fmt.Errorf("unexpected positional argument %q", f.Arg(0))
	}
	set := map[string]bool{}
	f.Visit(func(opt *flag.Flag) { set[opt.Name] = true })
	validEndpoint := func(ip string, p int) bool { return net.ParseIP(ip) != nil && p >= 1 && p <= 65535 }
	if !validEndpoint(*ip, *port) {
		return c, fmt.Errorf("supply -a IP and -p port (1..65535)")
	}
	if set["ja"] != set["jp"] || (set["ja"] && !validEndpoint(*ja, *jp)) {
		return c, fmt.Errorf("supply --ja IP and --jp port together")
	}
	if set["ja"] {
		c.seed = net.JoinHostPort(*ja, strconv.Itoa(*jp))
	}
	for _, ms := range []int{*ts, *tff, *tcp} {
		if ms < 1 || ms > 60000 {
			return c, fmt.Errorf("--ts, --tff and --tcp must each be in 1..60000 ms")
		}
	}
	c.stabilize, c.refresh, c.check = time.Duration(*ts)*time.Millisecond, time.Duration(*tff)*time.Millisecond, time.Duration(*tcp)*time.Millisecond
	if c.successors < 1 || c.successors > 32 {
		return c, fmt.Errorf("-r must be in 1..32")
	}
	if c.mode != "chord" && c.mode != "kademlia" {
		return c, fmt.Errorf("unknown mode %q", c.mode)
	}
	c.self.Address = net.JoinHostPort(*ip, strconv.Itoa(*port))
	c.self.ID = chord.Hash(c.self.Address)
	if set["i"] {
		digits, base := *override, 10
		if strings.HasPrefix(digits, "0x") {
			digits, base = digits[2:], 16
		}
		v, ok := new(big.Int).SetString(digits, base)
		if !ok || v.Sign() < 0 || v.BitLen() > chord.Bits {
			return c, fmt.Errorf("-i must be an unsigned 160-bit ID")
		}
		v.FillBytes(c.self.ID[:])
	}
	return c, nil
}
