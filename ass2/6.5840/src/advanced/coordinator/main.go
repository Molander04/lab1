package main

import (
	"6.5840/mradvanced"
	"flag"
	"log"
	"os"
	"path/filepath"
	"time"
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
	stateDir, err := filepath.Abs(*state)
	if err != nil {
		log.Fatal(err)
	}
	outputDir, err := filepath.Abs(*output)
	if err != nil {
		log.Fatal(err)
	}
	if err := os.MkdirAll(stateDir, 0755); err != nil {
		log.Fatal(err)
	}
	if err := os.MkdirAll(outputDir, 0755); err != nil {
		log.Fatal(err)
	}
	inputs := make([]string, flag.NArg())
	for i, input := range flag.Args() {
		inputs[i], err = filepath.Abs(input)
		if err != nil {
			log.Fatal(err)
		}
	}
	if err := os.Setenv("MR_COORDINATOR_LISTEN", *listen); err != nil {
		log.Fatal(err)
	}
	if err := os.Setenv("MR_OUTPUT_DIR", outputDir); err != nil {
		log.Fatal(err)
	}
	if err := os.Chdir(stateDir); err != nil {
		log.Fatal(err)
	}

	c := mradvanced.MakeCoordinator(inputs, *nReduce)
	for !c.Done() {
		time.Sleep(time.Second)
	}
	time.Sleep(time.Second)
}
