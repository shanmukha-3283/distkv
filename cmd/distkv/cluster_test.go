package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"distkv/internal/api"
	"distkv/internal/failure"
)

func TestParsePeers(t *testing.T) {
	got, err := parsePeers("n1=http://n1:8080, n2=127.0.0.1:8082")
	if err != nil {
		t.Fatalf("parsePeers() error = %v", err)
	}
	if got["n1"] != "http://n1:8080" || got["n2"] != "http://127.0.0.1:8082" {
		t.Fatalf("parsePeers() = %+v", got)
	}

	bad := []string{
		"n1=",
		"=http://n1:8080",
		"n1",
		"n1=http://a:1,",
		"n1=http://a:1,n1=http://b:2",
		"n1=ftp://a:1",
	}
	for _, raw := range bad {
		if _, err := parsePeers(raw); err == nil {
			t.Errorf("parsePeers(%q) = nil, want error", raw)
		}
	}
}

func TestClusterZeroAcknowledgedWriteLossOnNodeKill(t *testing.T) {
	origDetectorCfg := defaultDetectorConfig
	origHintInterval := defaultHintInterval
	defaultDetectorConfig = failure.Config{
		Interval:       25 * time.Millisecond,
		ProbeTimeout:   100 * time.Millisecond,
		SuspectTimeout: 80 * time.Millisecond,
		DownTimeout:    180 * time.Millisecond,
	}
	defaultHintInterval = 25 * time.Millisecond
	t.Cleanup(func() {
		defaultDetectorConfig = origDetectorCfg
		defaultHintInterval = origHintInterval
	})

	// Reserve 3 distinct loopback ports cleanly.
	addrs := make([]string, 3)
	listeners := make([]net.Listener, 3)
	for i := 0; i < 3; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("net.Listen() error = %v", err)
		}
		listeners[i] = ln
		addrs[i] = ln.Addr().String()
	}

	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	peerList := fmt.Sprintf("n1=http://%s,n2=http://%s,n3=http://%s", addrs[0], addrs[1], addrs[2])

	startNode := func(idx int, prebound net.Listener) (context.CancelFunc, <-chan int, *bytes.Buffer) {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		var out, errOut bytes.Buffer
		done := make(chan int, 1)
		ready := make(chan struct{})
		args := []string{
			"--id", fmt.Sprintf("n%d", idx+1),
			"--addr", addrs[idx],
			"--peers", peerList,
			"--data-dir", dirs[idx],
			"--fsync", "always",
			"--n", "3",
			"--w", "2",
			"--r", "2",
		}
		listen := func(network, address string) (net.Listener, error) {
			if prebound != nil {
				ln := prebound
				prebound = nil
				close(ready)
				return ln, nil
			}
			ln, err := net.Listen(network, address)
			if err == nil {
				close(ready)
			}
			return ln, err
		}
		go func() {
			done <- runWith(ctx, args, &out, &errOut, listen)
		}()
		select {
		case <-ready:
		case code := <-done:
			cancel()
			t.Fatalf("node n%d exited early with code %d; stderr=%q", idx+1, code, errOut.String())
		case <-time.After(5 * time.Second):
			cancel()
			t.Fatalf("timed out waiting for node n%d to listen", idx+1)
		}
		return cancel, done, &errOut
	}

	cancel1, done1, err1 := startNode(0, listeners[0])
	cancel2, done2, err2 := startNode(1, listeners[1])
	cancel3, done3, err3 := startNode(2, listeners[2])

	client := &http.Client{Timeout: 2 * time.Second}
	waitHealthy(t, client, "http://"+addrs[0])
	waitHealthy(t, client, "http://"+addrs[1])
	waitHealthy(t, client, "http://"+addrs[2])

	// Verify second open on an active data-dir fails due to file lock.
	var lockOut, lockErr bytes.Buffer
	if code := run(context.Background(), []string{"--addr", "127.0.0.1:0", "--data-dir", dirs[0]}, &lockOut, &lockErr); code != 1 {
		t.Fatalf("second run on locked data-dir exit = %d, want 1", code)
	}

	// Continuous workload recording every acknowledged (204) mutation.
	type expected struct {
		value   string
		deleted bool
	}
	var ackMu sync.Mutex
	acked := make(map[string]expected)
	preKillWrites := make(chan struct{})
	postKillWrites := make(chan struct{})
	stopWriter := make(chan struct{})
	var killed atomicBool
	writerDone := make(chan error, 1)

	go func() {
		preCount := 0
		postCount := 0
		preSignaled := false
		postSignaled := false
		for i := 0; ; i++ {
			select {
			case <-stopWriter:
				writerDone <- nil
				return
			default:
			}
			key := fmt.Sprintf("chaos-%d", i)
			val := fmt.Sprintf("val-%d", i)
			target := addrs[i%2] // alternate across surviving coordinators n1, n2
			req, _ := http.NewRequest(http.MethodPut, "http://"+target+"/kv/"+key, strings.NewReader(val))
			resp, err := client.Do(req)
			if err != nil {
				writerDone <- fmt.Errorf("PUT %s error: %w", key, err)
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusNoContent {
				writerDone <- fmt.Errorf("PUT %s status = %d, want 204", key, resp.StatusCode)
				return
			}

			// Exercise acknowledged deletes too.
			var exp expected
			if i%7 == 0 {
				delReq, _ := http.NewRequest(http.MethodDelete, "http://"+target+"/kv/"+key, nil)
				delResp, err := client.Do(delReq)
				if err != nil {
					writerDone <- fmt.Errorf("DELETE %s error: %w", key, err)
					return
				}
				_, _ = io.Copy(io.Discard, delResp.Body)
				_ = delResp.Body.Close()
				if delResp.StatusCode != http.StatusNoContent {
					writerDone <- fmt.Errorf("DELETE %s status = %d, want 204", key, delResp.StatusCode)
					return
				}
				exp = expected{deleted: true}
			} else {
				exp = expected{value: val}
			}

			ackMu.Lock()
			acked[key] = exp
			ackMu.Unlock()

			if killed.load() {
				postCount++
				if !postSignaled && postCount >= 15 {
					postSignaled = true
					close(postKillWrites)
				}
			} else {
				preCount++
				if !preSignaled && preCount >= 15 {
					preSignaled = true
					close(preKillWrites)
				}
			}
		}
	}()

	select {
	case <-preKillWrites:
	case err := <-writerDone:
		t.Fatalf("writer failed before node kill: %v", err)
	case <-time.After(5 * time.Second):
		close(stopWriter)
		t.Fatal("timed out waiting for pre-kill writes")
	}

	// Kill n3 mid-load.
	cancel3()
	if code := waitRun(t, done3); code != 0 {
		close(stopWriter)
		t.Fatalf("n3 shutdown exit = %d, stderr = %q", code, err3.String())
	}
	killed.store(true)

	// Continue writing while n3 is down.
	select {
	case <-postKillWrites:
	case err := <-writerDone:
		t.Fatalf("writer failed while n3 down: %v", err)
	case <-time.After(5 * time.Second):
		close(stopWriter)
		t.Fatal("timed out waiting for post-kill writes")
	}

	close(stopWriter)
	if err := <-writerDone; err != nil {
		t.Fatalf("writer error = %v", err)
	}

	// Wait for n1 to detect n3 as Down.
	waitRingNodeState(t, client, "http://"+addrs[0], "n3", "down", false)

	// Verify zero acknowledged writes lost across both surviving nodes.
	ackMu.Lock()
	snapshot := make(map[string]expected, len(acked))
	for k, v := range acked {
		snapshot[k] = v
	}
	ackMu.Unlock()

	if len(snapshot) < 30 {
		t.Fatalf("expected >= 30 acknowledged keys, got %d", len(snapshot))
	}
	for _, target := range []string{addrs[0], addrs[1]} {
		for k, exp := range snapshot {
			assertKV(t, client, "http://"+target, k, exp.value, exp.deleted)
		}
	}

	// Restart n3 on the same data-dir and address; verify convergence.
	cancel3, done3, err3 = startNode(2, nil)
	waitHealthy(t, client, "http://"+addrs[2])
	waitRingNodeState(t, client, "http://"+addrs[0], "n3", "alive", true)
	waitRingNodeState(t, client, "http://"+addrs[1], "n3", "alive", true)

	// Check n3's local replica directly via /internal/kv/{key} so we prove n3
	// itself converged (not just proxying reads from n1/n2).
	for k, exp := range snapshot {
		assertInternalReplica(t, client, "http://"+addrs[2], k, exp.value, exp.deleted)
	}

	// Clean shutdown of all 3 nodes.
	client.CloseIdleConnections()
	cancel1()
	cancel2()
	cancel3()
	for idx, ch := range []struct {
		done <-chan int
		err  *bytes.Buffer
	}{
		{done1, err1},
		{done2, err2},
		{done3, err3},
	} {
		if code := waitRun(t, ch.done); code != 0 {
			t.Errorf("n%d exit = %d, stderr = %q", idx+1, code, ch.err.String())
		}
	}
}

type atomicBool struct {
	mu sync.Mutex
	v  bool
}

func (b *atomicBool) load() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.v
}

func (b *atomicBool) store(v bool) {
	b.mu.Lock()
	b.v = v
	b.mu.Unlock()
}

func waitHealthy(t *testing.T, client *http.Client, baseURL string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get(baseURL + "/health")
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("node %s did not become healthy", baseURL)
}

func waitRingNodeState(t *testing.T, client *http.Client, baseURL, targetID, wantState string, wantZeroHints bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var last string
	for time.Now().Before(deadline) {
		resp, err := client.Get(baseURL + "/ring")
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
					if n.ID == targetID {
						last = fmt.Sprintf("state=%s pending_hints=%d", n.State, ringOut.PendingHints)
						if n.State == wantState && (!wantZeroHints || ringOut.PendingHints == 0) {
							return
						}
					}
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s /ring did not report %s=%s (wantZeroHints=%v); last=%s", baseURL, targetID, wantState, wantZeroHints, last)
}

func assertKV(t *testing.T, client *http.Client, baseURL, key, wantVal string, wantDeleted bool) {
	t.Helper()
	resp, err := client.Get(baseURL + "/kv/" + key)
	if err != nil {
		t.Fatalf("GET %s/kv/%s error = %v", baseURL, key, err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if wantDeleted {
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("GET %s/kv/%s status = %d (%q), want 404 (deleted)", baseURL, key, resp.StatusCode, body)
		}
		return
	}
	if resp.StatusCode != http.StatusOK || string(body) != wantVal {
		t.Fatalf("GET %s/kv/%s = (%d, %q), want (200, %q)", baseURL, key, resp.StatusCode, body, wantVal)
	}
}

func assertInternalReplica(t *testing.T, client *http.Client, baseURL, key, wantVal string, wantDeleted bool) {
	t.Helper()
	resp, err := client.Get(baseURL + "/internal/kv/" + key)
	if err != nil {
		t.Fatalf("GET %s/internal/kv/%s error = %v", baseURL, key, err)
	}
	var out api.ReplicaGetResponse
	err = json.NewDecoder(resp.Body).Decode(&out)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("decode %s/internal/kv/%s error = %v", baseURL, key, err)
	}
	if !out.Found {
		t.Fatalf("replica %s missing key %q after convergence", baseURL, key)
	}
	if wantDeleted {
		if !out.Tombstone {
			t.Fatalf("replica %s[%q] tombstone = false, want true (value=%q)", baseURL, key, string(out.Value))
		}
		return
	}
	if out.Tombstone || string(out.Value) != wantVal {
		t.Fatalf("replica %s[%q] = (value=%q, tomb=%v), want (%q, false)", baseURL, key, string(out.Value), out.Tombstone, wantVal)
	}
}

func TestClusterAntiEntropyConvergesColdKey(t *testing.T) {
	origInterval := defaultAntiEntropyInterval
	defaultAntiEntropyInterval = 30 * time.Millisecond
	t.Cleanup(func() { defaultAntiEntropyInterval = origInterval })

	addrs := make([]string, 3)
	listeners := make([]net.Listener, 3)
	for i := 0; i < 3; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("net.Listen() error = %v", err)
		}
		listeners[i] = ln
		addrs[i] = ln.Addr().String()
	}
	peerList := fmt.Sprintf("n1=http://%s,n2=http://%s,n3=http://%s", addrs[0], addrs[1], addrs[2])

	cancels := make([]context.CancelFunc, 3)
	dones := make([]<-chan int, 3)
	for i := 0; i < 3; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		cancels[i] = cancel
		done := make(chan int, 1)
		dones[i] = done
		ready := make(chan struct{})
		ln := listeners[i]
		args := []string{
			"--id", fmt.Sprintf("n%d", i+1),
			"--addr", addrs[i],
			"--peers", peerList,
			"--data-dir", t.TempDir(),
			"--fsync", "never",
			"--n", "3", "--w", "2", "--r", "2",
		}
		var out, errOut bytes.Buffer
		go func() {
			done <- runWith(ctx, args, &out, &errOut, func(string, string) (net.Listener, error) {
				close(ready)
				return ln, nil
			})
		}()
		<-ready
	}

	client := &http.Client{Timeout: 2 * time.Second}
	for i := 0; i < 3; i++ {
		waitHealthy(t, client, "http://"+addrs[i])
	}

	// Plant a cold key directly on n1 only (simulating a lost hint with no client
	// GETs to trigger read repair). Anti-entropy must push it to n2 and n3.
	payload, _ := json.Marshal(api.ReplicaPutRequest{
		Value:     []byte("recovered-via-merkle"),
		Timestamp: time.Now().UnixNano(),
		NodeID:    "n1",
	})
	req, _ := http.NewRequest(http.MethodPut, "http://"+addrs[0]+"/internal/kv/cold-key", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("PUT /internal/kv/cold-key error = %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT /internal/kv/cold-key status = %d, want 200", resp.StatusCode)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ok2 := checkInternalKV(client, "http://"+addrs[1], "cold-key", "recovered-via-merkle")
		ok3 := checkInternalKV(client, "http://"+addrs[2], "cold-key", "recovered-via-merkle")
		if ok2 && ok3 {
			for i := 0; i < 3; i++ {
				cancels[i]()
				if code := waitRun(t, dones[i]); code != 0 {
					t.Fatalf("node n%d shutdown exit = %d", i+1, code)
				}
			}
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("Merkle anti-entropy did not converge cold-key onto n2 and n3")
}

func checkInternalKV(client *http.Client, baseURL, key, want string) bool {
	resp, err := client.Get(baseURL + "/internal/kv/" + key)
	if err != nil {
		return false
	}
	var out api.ReplicaGetResponse
	err = json.NewDecoder(resp.Body).Decode(&out)
	_ = resp.Body.Close()
	return err == nil && resp.StatusCode == http.StatusOK && out.Found && !out.Tombstone && string(out.Value) == want
}
