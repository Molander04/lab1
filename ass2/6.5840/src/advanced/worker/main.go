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
	w := &mradvanced.Worker{ID: id, Address: *address, Coordinator: *coordinator, WorkDir: *work, Mapf: mapf, Reducef: reducef}
	go func() { log.Fatal(mradvanced.Serve(*listen, "Worker", w)) }()
	log.Fatal(w.Run())
}
