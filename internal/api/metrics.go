package api

import (
	"fmt"
	"strings"
	"sync/atomic"
)

// metrics holds label-free HTTP and key-value counters. Each counter is atomic
// so requests can update them while another request scrapes /metrics. A scrape
// loads counters independently and is therefore not a cross-counter snapshot.
type metrics struct {
	requests      atomic.Uint64
	serverErrors  atomic.Uint64
	kvBadRequests atomic.Uint64
	kvStoreErrors atomic.Uint64
	putOK         atomic.Uint64
	getHits       atomic.Uint64
	getMisses     atomic.Uint64
	deleteOK      atomic.Uint64
	deleteMisses  atomic.Uint64
}

func newMetrics() *metrics {
	return &metrics{}
}

func (m *metrics) render() string {
	counters := []struct {
		name  string
		help  string
		value uint64
	}{
		{"distkv_http_requests_total", "Total HTTP requests served.", m.requests.Load()},
		{"distkv_http_5xx_total", "Total HTTP 500 responses returned.", m.serverErrors.Load()},
		{"distkv_kv_bad_requests_total", "Total key-value requests rejected with 400 or 413.", m.kvBadRequests.Load()},
		{"distkv_kv_store_errors_total", "Total key-value requests that failed in the store.", m.kvStoreErrors.Load()},
		{"distkv_kv_put_ok_total", "Total successful PUT /kv/{key} requests.", m.putOK.Load()},
		{"distkv_kv_get_hits_total", "Total GET /kv/{key} requests that found a key.", m.getHits.Load()},
		{"distkv_kv_get_misses_total", "Total GET /kv/{key} requests that missed.", m.getMisses.Load()},
		{"distkv_kv_delete_ok_total", "Total successful DELETE /kv/{key} requests.", m.deleteOK.Load()},
		{"distkv_kv_delete_misses_total", "Total DELETE /kv/{key} requests for missing keys.", m.deleteMisses.Load()},
	}

	var b strings.Builder
	for _, c := range counters {
		fmt.Fprintf(&b, "# HELP %s %s\n", c.name, c.help)
		fmt.Fprintf(&b, "# TYPE %s counter\n", c.name)
		fmt.Fprintf(&b, "%s %d\n", c.name, c.value)
	}
	return b.String()
}
