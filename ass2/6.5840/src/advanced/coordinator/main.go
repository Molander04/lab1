package main

import (
	"6.5840/mradvanced"
	"flag"
	"log"
)

func main() {
	listen := flag.String("listen", ":1234", "coordinator TCP listen address")
	state := flag.String("state", "/data/state", "durable coordinator state directory")
	output := flag.String("output", "/data/output", "final output directory")
	nReduce := flag.Int("reduce", 10, "number of reduce tasks")
	flag.Parse()
	if flag.NArg() == 0 || *nReduce < 1 {
		log.Fatal("provide input files and a positive reduce count")
	}
	c := &mradvanced.Coordinator{StateDir: *state, OutputDir: *output, Inputs: flag.Args(), NReduce: *nReduce}
	log.Printf("advanced coordinator scaffold listening on %s; scheduling is not implemented", *listen)
	log.Fatal(mradvanced.Serve(*listen, "Coordinator", c))
}
