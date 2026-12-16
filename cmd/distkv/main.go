// Command distkv runs a single-node or replicated Dynamo-style key-value
// store node with a durable WAL and snapshot and an HTTP + JSON API.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"distkv/internal/api"
	"distkv/internal/failure"
	"distkv/internal/merkle"
	"distkv/internal/replication"
	"distkv/internal/ring"
	"distkv/internal/store"
	"distkv/internal/wal"
)

const defaultAddr = "127.0.0.1:8080"

var (
	shutdownTimeout            = 5 * time.Second
	defaultDetectorConfig      = failure.DefaultConfig()
	defaultHintInterval        = 500 * time.Millisecond
	defaultAntiEntropyInterval = 5 * time.Second
)

type listenFunc func(network, address string) (net.Listener, error)

func main() {
	ctx, stop := signalContext()
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// signalContext cancels on the first SIGINT/SIGTERM. Once a signal arrives it
// restores default handling so a second signal can terminate a stuck process.
func signalContext() (context.Context, func()) {
	ctx, cancel := context.WithCancel(context.Background())
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	done := make(chan struct{})
	var once sync.Once
	stop := func() {
		once.Do(func() {
			close(done)
			signal.Stop(sigCh)
			cancel()
		})
	}
	go func() {
		select {
		case <-sigCh:
			signal.Stop(sigCh)
			cancel()
		case <-done:
		}
	}()
	return ctx, stop
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return runWith(ctx, args, stdout, stderr, net.Listen)
}

func runWith(ctx context.Context, args []string, stdout, stderr io.Writer, listen listenFunc) int {
	flags := flag.NewFlagSet("distkv", flag.ContinueOnError)
	flags.SetOutput(stderr)
	addr := flags.String("addr", defaultAddr, "HTTP listen address")
	dataDir := flags.String("data-dir", "data", "directory for the WAL and snapshot")
	fsync := flags.String("fsync", "always", "fsync policy: always or never")
	maxValueBytes := flags.Int64("max-value-bytes", api.DefaultMaxValueBytes, "maximum PUT request body size in bytes")
	nodeID := flags.String("id", "", "node ID (enables cluster mode when set or when --peers is set)")
	peersFlag := flags.String("peers", "", "comma-separated peer list id=url (e.g. n1=http://n1:8080,n2=http://n2:8080)")
	nReplicas := flags.Int("n", replication.DefaultN, "replication factor N")
	wQuorum := flags.Int("w", replication.DefaultW, "write quorum W")
	rQuorum := flags.Int("r", replication.DefaultR, "read quorum R")

	if err := flags.Parse(args); err != nil {
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintf(stderr, "distkv: unexpected arguments: %v\n", flags.Args())
		return 2
	}
	if *maxValueBytes <= 0 {
		fmt.Fprintln(stderr, "distkv: max-value-bytes must be positive")
		return 2
	}
	if *nReplicas < 1 || *wQuorum < 1 || *rQuorum < 1 || *wQuorum > *nReplicas || *rQuorum > *nReplicas {
		fmt.Fprintf(stderr, "distkv: invalid quorum parameters n=%d w=%d r=%d\n", *nReplicas, *wQuorum, *rQuorum)
		return 2
	}

	policy, err := wal.ParseSyncPolicy(*fsync)
	if err != nil {
		fmt.Fprintln(stderr, "distkv:", err)
		return 2
	}

	clusterMode := *nodeID != "" || *peersFlag != ""
	var peers map[string]string
	if clusterMode {
		if *nodeID == "" {
			fmt.Fprintln(stderr, "distkv: --id is required in cluster mode")
			return 2
		}
		peers, err = parsePeers(*peersFlag)
		if err != nil {
			fmt.Fprintln(stderr, "distkv:", err)
			return 2
		}
		if _, ok := peers[*nodeID]; !ok {
			peers[*nodeID] = "http://" + *addr
		}
		if *nReplicas > len(peers) {
			fmt.Fprintf(stderr, "distkv: --n (%d) exceeds cluster node count (%d)\n", *nReplicas, len(peers))
			return 2
		}
	}

	s, err := store.Open(*dataDir, store.Options{SyncPolicy: policy})
	if err != nil {
		fmt.Fprintln(stderr, "distkv:", err)
		return 1
	}
	replay := s.ReplayResult()
	if replay.WALCorruptAt >= 0 {
		fmt.Fprintf(stderr, "distkv: warning: discarded %d byte(s) of corrupt WAL tail at offset %d\n", replay.WALDiscardedBytes, replay.WALCorruptAt)
	}

	ln, err := listen("tcp", *addr)
	if err != nil {
		fmt.Fprintln(stderr, "distkv:", err)
		if closeErr := s.Close(); closeErr != nil {
			fmt.Fprintln(stderr, "distkv:", closeErr)
		}
		return 1
	}
	if _, err := fmt.Fprintf(stdout, "distkv: listening on %s\n", ln.Addr()); err != nil {
		if closeErr := ln.Close(); closeErr != nil {
			fmt.Fprintln(stderr, "distkv: close listener:", closeErr)
		}
		fmt.Fprintln(stderr, "distkv: write listening banner:", err)
		if closeErr := s.Close(); closeErr != nil {
			fmt.Fprintln(stderr, "distkv:", closeErr)
		}
		return 1
	}
	if !isLoopbackAddr(ln.Addr()) {
		fmt.Fprintf(stderr, "distkv: warning: listening on non-loopback address %s\n", ln.Addr())
	}

	apiOpts := api.Options{MaxValueBytes: *maxValueBytes}
	var (
		coord        *replication.Coordinator
		peerClient   *http.Client
		detectorStop context.CancelFunc
		detectorDone chan struct{}
	)
	if clusterMode {
		var clusterCancel context.CancelFunc
		coord, peerClient, detectorDone, clusterCancel, err = setupCluster(s, *nodeID, *nReplicas, *wQuorum, *rQuorum, peers, &apiOpts)
		if err != nil {
			fmt.Fprintln(stderr, "distkv:", err)
			if closeErr := ln.Close(); closeErr != nil {
				fmt.Fprintln(stderr, "distkv: close listener:", closeErr)
			}
			if closeErr := s.Close(); closeErr != nil {
				fmt.Fprintln(stderr, "distkv:", closeErr)
			}
			return 1
		}
		detectorStop = clusterCancel
	}

	srv := &http.Server{
		Handler:           api.NewWithOptions(s, apiOpts),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ln)
	}()

	var runErr error
	select {
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			runErr = fmt.Errorf("serve: %w", err)
		}
		if closeErr := srv.Close(); closeErr != nil && !errors.Is(closeErr, http.ErrServerClosed) {
			runErr = errors.Join(runErr, fmt.Errorf("close server: %w", closeErr))
		}
	case <-ctx.Done():
		if detectorStop != nil {
			detectorStop()
		}
		if detectorDone != nil {
			if waitErr := waitChanWithTimeout(detectorDone, shutdownTimeout); waitErr != nil {
				runErr = errors.Join(runErr, fmt.Errorf("stop failure detector: %w", waitErr))
			}
			detectorDone = nil
		}
		if peerClient != nil {
			peerClient.CloseIdleConnections()
		}
		srv.SetKeepAlivesEnabled(false)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		err := srv.Shutdown(shutdownCtx)
		cancel()
		if err != nil {
			runErr = fmt.Errorf("shutdown: %w", err)
			if closeErr := srv.Close(); closeErr != nil && !errors.Is(closeErr, http.ErrServerClosed) {
				runErr = errors.Join(runErr, fmt.Errorf("force close server: %w", closeErr))
			}
		}
		if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
			runErr = errors.Join(runErr, fmt.Errorf("serve: %w", err))
		}
	}

	if detectorStop != nil {
		detectorStop()
	}
	if detectorDone != nil {
		if waitErr := waitChanWithTimeout(detectorDone, shutdownTimeout); waitErr != nil {
			runErr = errors.Join(runErr, fmt.Errorf("stop failure detector: %w", waitErr))
		}
	}
	if coord != nil {
		if closeErr := closeWithTimeout("coordinator", coord, shutdownTimeout); closeErr != nil {
			runErr = errors.Join(runErr, closeErr)
		}
	}
	if closeErr := closeWithTimeout("store", s, shutdownTimeout); closeErr != nil {
		runErr = errors.Join(runErr, closeErr)
	}
	if runErr != nil {
		fmt.Fprintln(stderr, "distkv:", runErr)
		return 1
	}
	return 0
}

func setupCluster(
	s *store.Store,
	nodeID string,
	n, w, r int,
	peers map[string]string,
	apiOpts *api.Options,
) (*replication.Coordinator, *http.Client, chan struct{}, context.CancelFunc, error) {
	nodeIDs := make([]string, 0, len(peers))
	for id := range peers {
		nodeIDs = append(nodeIDs, id)
	}
	sort.Strings(nodeIDs)

	hashRing, err := ring.New(ring.DefaultVnodes, nodeIDs...)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("build ring: %w", err)
	}

	peerClient := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        64,
			MaxIdleConnsPerHost: 16,
			IdleConnTimeout:     30 * time.Second,
		},
	}

	replicas := make(map[string]replication.Replica, len(nodeIDs))
	merklePeers := make(map[string]merkle.Peer)
	remotePeers := make(map[string]string)
	remoteIDs := make([]string, 0, len(nodeIDs))
	for _, id := range nodeIDs {
		if id == nodeID {
			localRep, err := api.NewLocalReplica(s)
			if err != nil {
				return nil, nil, nil, nil, err
			}
			replicas[id] = localRep
			continue
		}
		rep, err := api.NewPeerReplica(peers[id], peerClient)
		if err != nil {
			return nil, nil, nil, nil, err
		}
		mc, err := api.NewPeerMerkleClient(nodeID, peers[id], peerClient)
		if err != nil {
			return nil, nil, nil, nil, err
		}
		replicas[id] = rep
		merklePeers[id] = mc
		remotePeers[id] = peers[id]
		remoteIDs = append(remoteIDs, id)
	}

	var (
		detector     *failure.Detector
		detectorDone chan struct{}
		clusterCtx   context.Context
		clusterStop  context.CancelFunc
	)
	if len(remoteIDs) > 0 {
		prober, err := api.NewPeerProber(remotePeers, peerClient)
		if err != nil {
			return nil, nil, nil, nil, err
		}
		detector, err = failure.New(defaultDetectorConfig, prober, remoteIDs...)
		if err != nil {
			return nil, nil, nil, nil, fmt.Errorf("create failure detector: %w", err)
		}
		clusterCtx, clusterStop = context.WithCancel(context.Background())
		var bgWG sync.WaitGroup
		bgWG.Add(1)
		go func() {
			defer bgWG.Done()
			_ = detector.Run(clusterCtx)
		}()
		if defaultAntiEntropyInterval > 0 {
			bgWG.Add(1)
			go func() {
				defer bgWG.Done()
				runAntiEntropy(clusterCtx, s, hashRing, n, nodeID, remoteIDs, merklePeers, detector, defaultAntiEntropyInterval)
			}()
		}
		detectorDone = make(chan struct{})
		go func() {
			defer close(detectorDone)
			bgWG.Wait()
		}()
	}

	coord, err := replication.NewWithOptions(
		replication.Config{N: n, W: w, R: r},
		hashRing,
		nodeID,
		replicas,
		replication.Options{
			Detector:           detector,
			HintReplayInterval: defaultHintInterval,
		},
	)
	if err != nil {
		if clusterStop != nil {
			clusterStop()
		}
		if detectorDone != nil {
			<-detectorDone
		}
		return nil, nil, nil, nil, fmt.Errorf("create coordinator: %w", err)
	}

	apiOpts.Coordinator = coord
	apiOpts.VersionedStore = s
	apiOpts.Cluster = &api.ClusterInfo{
		NodeID:   nodeID,
		N:        n,
		W:        w,
		R:        r,
		Ring:     hashRing,
		Peers:    peers,
		Detector: detector,
	}
	return coord, peerClient, detectorDone, clusterStop, nil
}

func runAntiEntropy(
	ctx context.Context,
	s *store.Store,
	r *ring.Ring,
	n int,
	localID string,
	remoteIDs []string,
	merklePeers map[string]merkle.Peer,
	detector *failure.Detector,
	interval time.Duration,
) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, peerID := range remoteIDs {
				if ctx.Err() != nil {
					return
				}
				if detector != nil {
					if st, ok := detector.State(peerID); ok && st != failure.Alive {
						continue
					}
				}
				syncCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				_, _ = merkle.SyncPeer(
					syncCtx,
					s,
					api.SharedKeyFilter(r, n, localID, peerID),
					merkle.DefaultBuckets,
					merklePeers[peerID],
				)
				cancel()
			}
		}
	}
}

func parsePeers(raw string) (map[string]string, error) {
	peers := make(map[string]string)
	if strings.TrimSpace(raw) == "" {
		return peers, nil
	}
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			return nil, errors.New("empty peer entry in --peers")
		}
		id, addr, ok := strings.Cut(item, "=")
		id = strings.TrimSpace(id)
		addr = strings.TrimSpace(addr)
		if !ok || id == "" || addr == "" {
			return nil, fmt.Errorf("invalid peer %q: expected id=url", item)
		}
		if _, dup := peers[id]; dup {
			return nil, fmt.Errorf("duplicate peer id %q in --peers", id)
		}
		if !strings.Contains(addr, "://") {
			addr = "http://" + addr
		}
		u, err := url.Parse(addr)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("invalid peer url %q for %q", addr, id)
		}
		peers[id] = strings.TrimRight(addr, "/")
	}
	return peers, nil
}

type closer interface {
	Close() error
}

// closeWithTimeout bounds cleanup of a component (coordinator or store). A
// handler stuck in a slow WAL sync can hold the store's writer mutex, so this
// prevents shutdown from hanging forever even if the HTTP drain timed out.
func closeWithTimeout(name string, c closer, timeout time.Duration) error {
	done := make(chan error, 1)
	go func() {
		done <- c.Close()
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-done:
		if err != nil {
			return fmt.Errorf("close %s: %w", name, err)
		}
		return nil
	case <-timer.C:
		return fmt.Errorf("close %s: timed out after %s", name, timeout)
	}
}

func waitChanWithTimeout(ch <-chan struct{}, timeout time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ch:
		return nil
	case <-timer.C:
		return fmt.Errorf("timed out after %s", timeout)
	}
}

func isLoopbackAddr(addr net.Addr) bool {
	tcpAddr, ok := addr.(*net.TCPAddr)
	return ok && tcpAddr.IP.IsLoopback()
}
