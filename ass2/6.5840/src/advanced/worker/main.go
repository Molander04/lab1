package main

import (
	"6.5840/mr"
	"6.5840/mradvanced"
	"flag"
	"log"
	"os"
	"plugin"
)

func main() {
	coordinator := flag.String("coordinator", "coordinator:1234", "coordinator TCP address")
	listen := flag.String("listen", ":1235", "worker TCP listen address")
	address := flag.String("address", "", "worker address advertised to peers")
	work := flag.String("work", "/work", "worker-local intermediate directory")
	app := flag.String("plugin", "/app/wc.so", "MapReduce plugin")
	flag.Parse()
	id, err := os.Hostname()
	if err != nil {
		log.Fatal(err)
	}
	if *address == "" {
		*address = id + ":1235"
	}
	p, err := plugin.Open(*app)
	if err != nil {
		log.Fatal(err)
	}
	m, err := p.Lookup("Map")
	if err != nil {
		log.Fatal(err)
	}
	r, err := p.Lookup("Reduce")
	if err != nil {
		log.Fatal(err)
	}
	mapf, ok := m.(func(string, string) []mr.KeyValue)
	if !ok {
		log.Fatal("invalid Map signature")
	}
	reducef, ok := r.(func(string, []string) string)
	if !ok {
		log.Fatal("invalid Reduce signature")
	}
	for key, value := range map[string]string{
		"MR_COORDINATOR_ADDR": *coordinator,
		"MR_WORKER_LISTEN":    *listen,
		"MR_WORKER_ADDRESS":   *address,
		"MR_WORKER_DIR":       *work,
	} {
		if err := os.Setenv(key, value); err != nil {
			log.Fatal(err)
		}
	}
	mradvanced.Worker(mapf, reducef)
}
