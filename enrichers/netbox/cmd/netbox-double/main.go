// Command netbox-double serves the NetBox test double (package netboxtest) with
// the demo exporters, for the Docker demo and manual tries:
//
//	netbox-double -addr :8000
//	curl -H 'Authorization: Token x' http://localhost:8000/api/dcim/devices/
//	curl http://localhost:8000/_calls
package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"github.com/metajar/sanzu/enrichers/netbox/netboxtest"
)

func main() {
	var opts netboxtest.Options
	addr := flag.String("addr", ":8000", "listen address")
	flag.StringVar(&opts.Token, "token", "", "the only API token accepted (empty: any)")
	flag.IntVar(&opts.Devices, "devices", 0, "generated devices, on top of the demo ones")
	flag.IntVar(&opts.InterfacesPerDevice, "interfaces-per-device", 48, "interfaces of each generated device")
	flag.DurationVar(&opts.Latency, "latency", 0, "delay before every API answer")
	flag.Float64Var(&opts.FailRate, "fail-rate", 0, "share of API requests answered with HTTP 500 (0-1)")
	flag.Uint64Var(&opts.Seed, "seed", 1, "seed of the generated data and failures")
	flag.Parse()
	opts.Demo = true

	server := &http.Server{Addr: *addr, Handler: netboxtest.New(opts), ReadHeaderTimeout: 10 * time.Second}
	log.Printf("netbox-double on %s", *addr)
	log.Fatal(server.ListenAndServe())
}
