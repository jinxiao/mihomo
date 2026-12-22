//go:build go1.24

package dns

import (
	"context"
	"runtime"
	"testing"
	"time"
	"weak"
)

func TestDoHTransportReleasesOwner(t *testing.T) {
	for _, protocol := range []string{"http2", "http3"} {
		t.Run(protocol, func(t *testing.T) {
			params := map[string]string{}
			if protocol == "http3" {
				params["h3"] = "true"
			}
			// H3-only probes the UDP route without sending a DNS query.
			d := newDoHClient("https://127.0.0.1:443/dns-query", nil, false, params, nil, "").(*dnsOverHTTPS)
			client, _, err := d.getClient(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if isHTTP3(client) != (protocol == "http3") {
				t.Fatal("unexpected transport")
			}
			// Transport workers can remain reachable after a resolver reload.
			defer runtime.KeepAlive(client)
			ref := weak.Make(d)
			d = nil
			for i := 0; i < 10; i++ {
				runtime.GC()
				if ref.Value() == nil {
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
			t.Fatal("transport still retains the old DoH client")
		})
	}
}
