// Command bench is an HTTP load generator for distkv that measures throughput
// and p50/p95/p99 latency against external clusters or locally spawned nodes.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type config struct {
	urls            []string
	nodes           int
	bin             string
	fsync           string
	n, w, r         int
	requests        int
	concurrency     int
	readRatio       float64
	keys            int
	valueBytes      int
	timeout         time.Duration
	measureRecovery bool
}

type summary struct {
	TotalRequests int           `json:"total_requests"`
	Succeeded     int           `json:"succeeded"`
	Failed        int           `json:"failed"`
	Elapsed       time.Duration `json:"elapsed"`
	Throughput    float64       `json:"throughput_ops_sec"`
	All           latencyStats  `json:"all"`
	Puts          latencyStats  `json:"puts"`
	Gets          latencyStats  `json:"gets"`
}

type latencyStats struct {
	Count int           `json:"count"`
	Min   time.Duration `json:"min"`
	Mean  time.Duration `json:"mean"`
	P50   time.Duration `json:"p50"`
	P95   time.Duration `json:"p95"`
	P99   time.Duration `json:"p99"`
	Max   time.Duration `json:"max"`
}

type recoveryResult struct {
	PreKillKeys    int           `json:"pre_kill_keys"`
	DuringKillKeys int           `json:"during_kill_keys"`
	AckedLost      int           `json:"acked_lost"`
	RecoveryTime   time.Duration `json:"recovery_time"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	cfg, code := parseFlags(args, stderr)
	if code != 0 {
		return code
	}

	urls := cfg.urls
	var cleanup func()
	var spawned []*spawnedNode
	if cfg.nodes > 0 {
		var err error
		spawned, urls, cleanup, err = startLocalCluster(ctx, cfg)
		if err != nil {
			fmt.Fprintln(stderr, "bench:", err)
			return 1
		}
		defer cleanup()
	}

	client := newBenchClient(cfg.timeout, cfg.concurrency, len(urls))
	if cfg.readRatio > 0 {
		if err := preseed(ctx, client, urls, cfg.keys, cfg.valueBytes, cfg.concurrency); err != nil {
			fmt.Fprintln(stderr, "bench: preseed:", err)
			return 1
		}
	}

	res := runWorkload(ctx, client, urls, cfg)
	printSummary(stdout, cfg, urls, res)

	if cfg.measureRecovery {
		if len(spawned) < 3 {
			fmt.Fprintln(stderr, "bench: --measure-recovery requires --nodes >= 3")
			return 2
		}
		rec, err := measureNodeRecovery(ctx, client, spawned, cfg)
		if err != nil {
			fmt.Fprintln(stderr, "bench: recovery measurement:", err)
			return 1
		}
		fmt.Fprintf(stdout, "\nRecovery measurement (kill node %s -> restart):\n", spawned[len(spawned)-1].id)
		fmt.Fprintf(stdout, "  pre-kill acked writes:  %d\n", rec.PreKillKeys)
		fmt.Fprintf(stdout, "  during-kill acked:      %d\n", rec.DuringKillKeys)
		fmt.Fprintf(stdout, "  acked writes lost:      %d\n", rec.AckedLost)
		fmt.Fprintf(stdout, "  recovery to convergence:%s\n", rec.RecoveryTime.Round(time.Millisecond))
	}

	if res.Failed > 0 {
		return 1
	}
	return 0
}

func parseFlags(args []string, stderr io.Writer) (config, int) {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	fs.SetOutput(stderr)

	urlsRaw := fs.String("urls", "", "comma-separated target node base URLs (default http://127.0.0.1:8080 when --nodes=0)")
	nodes := fs.Int("nodes", 0, "spawn N local distkv processes for the benchmark (0 uses --urls)")
	bin := fs.String("bin", filepath.Join("build", "distkv"), "path to distkv binary when --nodes > 0")
	fsync := fs.String("fsync", "always", "fsync policy for spawned nodes: always or never")
	nVal := fs.Int("n", 3, "replication factor N for spawned cluster (--nodes > 1)")
	wVal := fs.Int("w", 2, "write quorum W for spawned cluster (--nodes > 1)")
	rVal := fs.Int("r", 2, "read quorum R for spawned cluster (--nodes > 1)")
	requests := fs.Int("requests", 1000, "total benchmark requests")
	concurrency := fs.Int("concurrency", 16, "concurrent worker goroutines")
	readRatio := fs.Float64("read-ratio", 0.5, "fraction of GET requests in [0.0, 1.0]")
	keys := fs.Int("keys", 500, "distinct keyspace size")
	valueBytes := fs.Int("value-bytes", 256, "PUT payload size in bytes")
	timeout := fs.Duration("timeout", 5*time.Second, "per-request HTTP timeout")
	measureRecovery := fs.Bool("measure-recovery", false, "kill and restart a node after workload to measure recovery time (requires --nodes >= 3)")

	if err := fs.Parse(args); err != nil {
		return config{}, 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(stderr, "bench: unexpected arguments: %v\n", fs.Args())
		return config{}, 2
	}
	if *nodes < 0 {
		fmt.Fprintln(stderr, "bench: --nodes must not be negative")
		return config{}, 2
	}
	if *nodes > 0 && *urlsRaw != "" {
		fmt.Fprintln(stderr, "bench: --urls and --nodes cannot be combined")
		return config{}, 2
	}
	if *requests <= 0 || *concurrency <= 0 || *keys <= 0 || *valueBytes < 0 || *timeout <= 0 {
		fmt.Fprintln(stderr, "bench: --requests, --concurrency, --keys, and --timeout must be positive and --value-bytes >= 0")
		return config{}, 2
	}
	if *readRatio < 0 || *readRatio > 1 {
		fmt.Fprintln(stderr, "bench: --read-ratio must be between 0.0 and 1.0")
		return config{}, 2
	}
	if *fsync != "always" && *fsync != "never" {
		fmt.Fprintln(stderr, "bench: --fsync must be always or never")
		return config{}, 2
	}
	if *nodes > 1 && (*nVal < 1 || *wVal < 1 || *rVal < 1 || *wVal > *nVal || *rVal > *nVal || *nVal > *nodes) {
		fmt.Fprintf(stderr, "bench: invalid quorum n=%d w=%d r=%d for %d nodes\n", *nVal, *wVal, *rVal, *nodes)
		return config{}, 2
	}
	if *measureRecovery && *nodes < 3 {
		fmt.Fprintln(stderr, "bench: --measure-recovery requires --nodes >= 3")
		return config{}, 2
	}

	var urls []string
	if *nodes == 0 {
		raw := *urlsRaw
		if strings.TrimSpace(raw) == "" {
			raw = "http://127.0.0.1:8080"
		}
		for _, part := range strings.Split(raw, ",") {
			u := strings.TrimRight(strings.TrimSpace(part), "/")
			if u == "" {
				fmt.Fprintln(stderr, "bench: empty URL in --urls")
				return config{}, 2
			}
			urls = append(urls, u)
		}
	}

	return config{
		urls:            urls,
		nodes:           *nodes,
		bin:             *bin,
		fsync:           *fsync,
		n:               *nVal,
		w:               *wVal,
		r:               *rVal,
		requests:        *requests,
		concurrency:     *concurrency,
		readRatio:       *readRatio,
		keys:            *keys,
		valueBytes:      *valueBytes,
		timeout:         *timeout,
		measureRecovery: *measureRecovery,
	}, 0
}

func newBenchClient(timeout time.Duration, concurrency, numHosts int) *http.Client {
	if numHosts < 1 {
		numHosts = 1
	}
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			MaxIdleConns:        concurrency*numHosts + 16,
			MaxIdleConnsPerHost: concurrency + 8,
			IdleConnTimeout:     30 * time.Second,
		},
	}
}

func preseed(ctx context.Context, client *http.Client, urls []string, numKeys, valueBytes, concurrency int) error {
	payload := bytes.Repeat([]byte("a"), valueBytes)
	var next atomic.Int64
	workers := concurrency
	if workers > numKeys {
		workers = numKeys
	}
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				idx := int(next.Add(1) - 1)
				if idx >= numKeys {
					return
				}
				target := fmt.Sprintf("%s/kv/bench-%d", urls[idx%len(urls)], idx)
				req, err := http.NewRequestWithContext(ctx, http.MethodPut, target, bytes.NewReader(payload))
				if err != nil {
					errCh <- err
					return
				}
				resp, err := client.Do(req)
				if err != nil {
					errCh <- err
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusNoContent {
					errCh <- fmt.Errorf("PUT %s status = %d", target, resp.StatusCode)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		return err
	}
	return nil
}

func runWorkload(ctx context.Context, client *http.Client, urls []string, cfg config) summary {
	payload := bytes.Repeat([]byte("v"), cfg.valueBytes)
	var next atomic.Int64
	var succeeded atomic.Int64
	var failed atomic.Int64

	type workerSamples struct {
		puts []time.Duration
		gets []time.Duration
	}
	samples := make([]workerSamples, cfg.concurrency)

	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < cfg.concurrency; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(workerID+1) * 1000003))
			var puts, gets []time.Duration
			for {
				seq := int(next.Add(1) - 1)
				if seq >= cfg.requests {
					break
				}
				if ctx.Err() != nil {
					failed.Add(1)
					continue
				}
				keyIdx := rng.Intn(cfg.keys)
				baseURL := urls[seq%len(urls)]
				target := fmt.Sprintf("%s/kv/bench-%d", baseURL, keyIdx)

				isGet := rng.Float64() < cfg.readRatio
				t0 := time.Now()
				var err error
				var status int
				if isGet {
					status, err = doGet(ctx, client, target)
				} else {
					status, err = doPut(ctx, client, target, payload)
				}
				lat := time.Since(t0)

				ok := err == nil && ((isGet && (status == http.StatusOK || status == http.StatusNotFound)) || (!isGet && status == http.StatusNoContent))
				if !ok {
					failed.Add(1)
					continue
				}
				succeeded.Add(1)
				if isGet {
					gets = append(gets, lat)
				} else {
					puts = append(puts, lat)
				}
			}
			samples[workerID] = workerSamples{puts: puts, gets: gets}
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)

	var allLats, putLats, getLats []time.Duration
	for _, s := range samples {
		putLats = append(putLats, s.puts...)
		getLats = append(getLats, s.gets...)
		allLats = append(allLats, s.puts...)
		allLats = append(allLats, s.gets...)
	}

	okCount := int(succeeded.Load())
	throughput := 0.0
	if elapsed > 0 {
		throughput = float64(okCount) / elapsed.Seconds()
	}

	return summary{
		TotalRequests: cfg.requests,
		Succeeded:     okCount,
		Failed:        int(failed.Load()),
		Elapsed:       elapsed,
		Throughput:    throughput,
		All:           computeStats(allLats),
		Puts:          computeStats(putLats),
		Gets:          computeStats(getLats),
	}
}

func doPut(ctx context.Context, client *http.Client, target string, payload []byte) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, target, bytes.NewReader(payload))
	if err != nil {
		return 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

func doGet(ctx context.Context, client *http.Client, target string) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

func computeStats(durations []time.Duration) latencyStats {
	n := len(durations)
	if n == 0 {
		return latencyStats{}
	}
	sorted := make([]time.Duration, n)
	copy(sorted, durations)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	var total time.Duration
	for _, d := range sorted {
		total += d
	}

	return latencyStats{
		Count: n,
		Min:   sorted[0],
		Mean:  total / time.Duration(n),
		P50:   percentile(sorted, 0.50),
		P95:   percentile(sorted, 0.95),
		P99:   percentile(sorted, 0.99),
		Max:   sorted[n-1],
	}
}

// percentile computes the nearest-rank percentile on a non-empty sorted slice.
func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	if p <= 0 {
		return sorted[0]
	}
	if p >= 1 {
		return sorted[len(sorted)-1]
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func printSummary(w io.Writer, cfg config, urls []string, s summary) {
	fmt.Fprintf(w, "distkv bench: nodes=%d concurrency=%d requests=%d read_ratio=%.2f value_bytes=%d fsync=%s\n",
		len(urls), cfg.concurrency, cfg.requests, cfg.readRatio, cfg.valueBytes, cfg.fsync)
	fmt.Fprintf(w, "  elapsed:    %s\n", s.Elapsed.Round(time.Millisecond))
	fmt.Fprintf(w, "  succeeded:  %d / %d (failed=%d)\n", s.Succeeded, s.TotalRequests, s.Failed)
	fmt.Fprintf(w, "  throughput: %.1f ops/sec\n", s.Throughput)
	printLatencyLine(w, "all ", s.All)
	if s.Puts.Count > 0 {
		printLatencyLine(w, "put ", s.Puts)
	}
	if s.Gets.Count > 0 {
		printLatencyLine(w, "get ", s.Gets)
	}
}

func printLatencyLine(w io.Writer, label string, st latencyStats) {
	fmt.Fprintf(w, "  %s (n=%d): min=%s p50=%s p95=%s p99=%s max=%s mean=%s\n",
		label,
		st.Count,
		st.Min.Round(time.Microsecond),
		st.P50.Round(time.Microsecond),
		st.P95.Round(time.Microsecond),
		st.P99.Round(time.Microsecond),
		st.Max.Round(time.Microsecond),
		st.Mean.Round(time.Microsecond),
	)
}

type spawnedNode struct {
	id      string
	addr    string
	url     string
	dataDir string
	args    []string
	cmd     *exec.Cmd
	done    chan error
}

func startLocalCluster(ctx context.Context, cfg config) ([]*spawnedNode, []string, func(), error) {
	tempRoot, err := os.MkdirTemp("", "distkv-bench-*")
	if err != nil {
		return nil, nil, nil, err
	}

	addrs, err := reservePorts(cfg.nodes)
	if err != nil {
		_ = os.RemoveAll(tempRoot)
		return nil, nil, nil, err
	}

	var peerParts []string
	for i, addr := range addrs {
		peerParts = append(peerParts, fmt.Sprintf("node%d=http://%s", i+1, addr))
	}
	peersFlag := strings.Join(peerParts, ",")

	nodes := make([]*spawnedNode, 0, cfg.nodes)
	urls := make([]string, 0, cfg.nodes)
	stopAll := func() {
		for _, n := range nodes {
			if n.cmd != nil && n.cmd.Process != nil {
				_ = n.cmd.Process.Signal(syscall.SIGTERM)
			}
		}
		for _, n := range nodes {
			if n.done != nil {
				select {
				case <-n.done:
				case <-time.After(3 * time.Second):
					if n.cmd != nil && n.cmd.Process != nil {
						_ = n.cmd.Process.Kill()
						<-n.done
					}
				}
			}
		}
		_ = os.RemoveAll(tempRoot)
	}

	for i, addr := range addrs {
		id := fmt.Sprintf("node%d", i+1)
		dataDir := filepath.Join(tempRoot, id)
		args := []string{
			"--addr", addr,
			"--data-dir", dataDir,
			"--fsync", cfg.fsync,
		}
		if cfg.nodes > 1 {
			args = append(args,
				"--id", id,
				"--peers", peersFlag,
				"--n", fmt.Sprintf("%d", cfg.n),
				"--w", fmt.Sprintf("%d", cfg.w),
				"--r", fmt.Sprintf("%d", cfg.r),
			)
		}
		n := &spawnedNode{
			id:      id,
			addr:    addr,
			url:     "http://" + addr,
			dataDir: dataDir,
			args:    args,
		}
		if err := n.start(cfg.bin); err != nil {
			stopAll()
			return nil, nil, nil, err
		}
		nodes = append(nodes, n)
		urls = append(urls, n.url)
	}

	client := newBenchClient(2*time.Second, 4, len(urls))
	for _, n := range nodes {
		if err := waitHealthy(ctx, client, n.url, 10*time.Second); err != nil {
			stopAll()
			return nil, nil, nil, err
		}
	}
	return nodes, urls, stopAll, nil
}

func (n *spawnedNode) start(bin string) error {
	cmd := exec.Command(bin, n.args...)
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s: %w", n.id, err)
	}
	n.cmd = cmd
	done := make(chan error, 1)
	n.done = done
	go func() {
		done <- cmd.Wait()
	}()
	return nil
}

func reservePorts(count int) ([]string, error) {
	listeners := make([]net.Listener, 0, count)
	addrs := make([]string, 0, count)
	for i := 0; i < count; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			for _, l := range listeners {
				_ = l.Close()
			}
			return nil, err
		}
		listeners = append(listeners, ln)
		addrs = append(addrs, ln.Addr().String())
	}
	for _, l := range listeners {
		_ = l.Close()
	}
	return addrs, nil
}

func waitHealthy(ctx context.Context, client *http.Client, baseURL string, maxWait time.Duration) error {
	deadline := time.Now().Add(maxWait)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/health", nil)
		resp, err := client.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for %s/health", baseURL)
}

func measureNodeRecovery(ctx context.Context, client *http.Client, nodes []*spawnedNode, cfg config) (recoveryResult, error) {
	survivor := nodes[0]
	target := nodes[len(nodes)-1]

	acked := make(map[string]string)
	const preCount = 25
	const duringCount = 25
	payload := bytes.Repeat([]byte("r"), cfg.valueBytes)

	for i := 0; i < preCount; i++ {
		k := fmt.Sprintf("rec-pre-%d", i)
		if status, err := doPut(ctx, client, survivor.url+"/kv/"+k, payload); err != nil || status != http.StatusNoContent {
			return recoveryResult{}, fmt.Errorf("pre-kill PUT %s failed: status=%d err=%v", k, status, err)
		}
		acked[k] = string(payload)
	}

	if err := target.cmd.Process.Kill(); err != nil {
		return recoveryResult{}, fmt.Errorf("kill %s: %w", target.id, err)
	}
	<-target.done

	// Wait until survivor marks target down so hinted handoff queues for it.
	if err := waitRingState(ctx, client, survivor.url, target.id, "down", false, 10*time.Second); err != nil {
		return recoveryResult{}, err
	}

	for i := 0; i < duringCount; i++ {
		k := fmt.Sprintf("rec-during-%d", i)
		if status, err := doPut(ctx, client, survivor.url+"/kv/"+k, payload); err != nil || status != http.StatusNoContent {
			return recoveryResult{}, fmt.Errorf("during-kill PUT %s failed: status=%d err=%v", k, status, err)
		}
		acked[k] = string(payload)
	}

	ackedLost := 0
	for k, want := range acked {
		if ok, err := verifyKey(ctx, client, survivor.url+"/kv/"+k, want); err != nil || !ok {
			ackedLost++
		}
	}

	// Restart target on the same data directory and measure full recovery.
	restartStart := time.Now()
	if err := target.start(cfg.bin); err != nil {
		return recoveryResult{}, err
	}
	if err := waitHealthy(ctx, client, target.url, 10*time.Second); err != nil {
		return recoveryResult{}, err
	}
	if err := waitRingState(ctx, client, survivor.url, target.id, "alive", true, 15*time.Second); err != nil {
		return recoveryResult{}, err
	}
	for k, want := range acked {
		if ok, err := verifyInternalKey(ctx, client, target.url+"/internal/kv/"+k, want); err != nil || !ok {
			return recoveryResult{}, fmt.Errorf("recovered node %s missing or mismatched key %s (ok=%v err=%v)", target.id, k, ok, err)
		}
	}
	recoveryTime := time.Since(restartStart)

	return recoveryResult{
		PreKillKeys:    preCount,
		DuringKillKeys: duringCount,
		AckedLost:      ackedLost,
		RecoveryTime:   recoveryTime,
	}, nil
}

func waitRingState(ctx context.Context, client *http.Client, baseURL, nodeID, wantState string, wantZeroHints bool, maxWait time.Duration) error {
	deadline := time.Now().Add(maxWait)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/ring", nil)
		resp, err := client.Do(req)
		if err == nil {
			var ringOut struct {
				PendingHints int `json:"pending_hints"`
				Nodes        []struct {
					ID    string `json:"id"`
					State string `json:"state"`
				} `json:"nodes"`
			}
			decodeErr := json.NewDecoder(resp.Body).Decode(&ringOut)
			_ = resp.Body.Close()
			if decodeErr == nil {
				for _, n := range ringOut.Nodes {
					if n.ID == nodeID && n.State == wantState && (!wantZeroHints || ringOut.PendingHints == 0) {
						return nil
					}
				}
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for %s /ring %s=%s (wantZeroHints=%v)", baseURL, nodeID, wantState, wantZeroHints)
}

func verifyKey(ctx context.Context, client *http.Client, target, want string) (bool, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	resp, err := client.Do(req)
	if err != nil {
		return false, err
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return false, err
	}
	return resp.StatusCode == http.StatusOK && string(body) == want, nil
}

func verifyInternalKey(ctx context.Context, client *http.Client, target, want string) (bool, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	resp, err := client.Do(req)
	if err != nil {
		return false, err
	}
	var out struct {
		Found     bool   `json:"found"`
		Value     []byte `json:"value"`
		Tombstone bool   `json:"tombstone"`
	}
	err = json.NewDecoder(resp.Body).Decode(&out)
	_ = resp.Body.Close()
	if err != nil {
		return false, err
	}
	return resp.StatusCode == http.StatusOK && out.Found && !out.Tombstone && string(out.Value) == want, nil
}
