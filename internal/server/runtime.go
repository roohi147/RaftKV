package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
	"github.com/roohi147/raftkv/internal/clock"
	"github.com/roohi147/raftkv/internal/config"
	"github.com/roohi147/raftkv/internal/kv"
	"github.com/roohi147/raftkv/internal/metrics"
	"github.com/roohi147/raftkv/internal/raft"
	"github.com/roohi147/raftkv/internal/security"
	"github.com/roohi147/raftkv/internal/snapshot"
	"github.com/roohi147/raftkv/internal/storage"
	"github.com/roohi147/raftkv/internal/transport"
	"github.com/roohi147/raftkv/internal/wal"
)

const recentAppliedWindow = 4096

// RuntimeOptions configures a complete RaftKV node runtime (storage, Raft,
// KV state machine, peer & client gRPC services, and HTTP admin server).
type RuntimeOptions struct {
	Config             config.Config
	ClientAddrs        map[string]string
	Logger             *slog.Logger
	Clock              clock.Clock
	PeerServerCreds    credentials.TransportCredentials
	PeerDialCreds      credentials.TransportCredentials
	ClientServerCreds  credentials.TransportCredentials
	AuthFn             AuthFunc
	ContextAuthFn      ContextAuthFunc
	TokenStore         *security.TokenStore
	CertReloader       *security.CertReloader
	AuditLogger        *security.AuditLogger
	RateLimiter        *security.RateLimiter
	ConcurrencyLimiter *security.ConcurrencyLimiter
	Metrics            *metrics.Registry
	MetricsFn          MetricsRecorder
}

type applyOutcome struct {
	term uint64
	res  kv.ApplyResult
	err  error
}

type applyWaiter struct {
	term uint64
	ch   chan applyOutcome
}

type readBarrier struct {
	target uint64
	ch     chan struct{}
}

// NodeRuntime wires WAL, snapshots, KV store, Raft consensus, gRPC transport,
// client/admin gRPC services, and the HTTP admin server into one runnable node.
type NodeRuntime struct {
	cfg         config.Config
	clientAddrs map[string]string
	logger      *slog.Logger
	clk         clock.Clock

	walStore         *wal.WAL
	snapStore        *snapshot.Store
	raftStorage      *raft.WALStorage
	store            *kv.Store
	raftNode         *raft.Node
	trans            *transport.GRPCTransport
	adminHTTP        *AdminServer
	tokenStore       *security.TokenStore
	certReloader     *security.CertReloader
	auditLogger      *security.AuditLogger
	metricsReg       *metrics.Registry
	applyCh          chan raft.ApplyMsg
	startupCommitIdx uint64

	clientLis net.Listener
	clientSrv *grpc.Server

	applyExecMu   sync.Mutex
	mu            sync.Mutex
	appliedIdx    uint64
	appliedTerm   uint64
	sinceSnap     uint64
	applyWaiters  map[uint64]applyWaiter
	recentApplied map[uint64]applyOutcome
	recentOrder   []uint64
	readBarriers  []*readBarrier

	scanSnapMu     sync.Mutex
	scanSnaps      map[uint64]*scanSnapSession
	nextScanSnapID uint64

	cachedTerm          atomic.Uint64
	cachedRole          atomic.Value // string
	stopping            atomic.Bool
	storageErr          atomic.Pointer[error]
	periodicSnapRunning atomic.Bool

	applyStopCh chan struct{}
	snapCtx     context.Context
	snapCancel  context.CancelFunc
	snapWg      sync.WaitGroup
	secCtx      context.Context
	secCancel   context.CancelFunc
	wg          sync.WaitGroup
	stopOnce    sync.Once
	stopErr     error
}

// NewNodeRuntime initializes all node subsystems from cfg and opens durable WAL
// and snapshot state from cfg.DataDir. Call Start() to begin serving traffic.
func NewNodeRuntime(opts RuntimeOptions) (*NodeRuntime, error) {
	cfg := opts.Config
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Clock == nil {
		opts.Clock = clock.NewReal()
	}

	walDir := filepath.Join(cfg.DataDir, "wal")
	snapDir := filepath.Join(cfg.DataDir, "snapshots")

	snapStore, err := snapshot.NewStore(snapDir, cfg.SnapshotRetain, opts.Logger)
	if err != nil {
		return nil, fmt.Errorf("server: open snapshot store: %w", err)
	}

	mReg := opts.Metrics
	if mReg == nil {
		mReg = metrics.NewRegistry()
	}

	syncPolicy := wal.SyncAlways
	if cfg.Fsync == "batch" {
		syncPolicy = wal.SyncBatch
	}
	w, recState, err := wal.Open(wal.Options{
		Dir:         walDir,
		SegmentSize: cfg.WALSegmentSize,
		SyncPolicy:  syncPolicy,
		BatchWindow: 2 * time.Millisecond,
		Logger:      opts.Logger,
		OnSync:      mReg.ObserveWALFsync,
	})
	if err != nil {
		return nil, fmt.Errorf("server: open wal: %w", err)
	}

	var (
		kvStore    *kv.Store
		snapCancel context.CancelFunc
		secCancel  context.CancelFunc
	)
	cleanupOnErr := func() {
		if secCancel != nil {
			secCancel()
		}
		if snapCancel != nil {
			snapCancel()
		}
		if kvStore != nil {
			if storeCloseErr := kvStore.Close(); storeCloseErr != nil {
				opts.Logger.Error("server: close kv store after init error", "err", storeCloseErr)
			}
		}
		if closeErr := w.Close(); closeErr != nil {
			opts.Logger.Error("server: close wal after init error", "err", closeErr)
		}
	}

	var (
		eng    storage.Engine
		engErr error
	)
	if cfg.StorageEngine == "lsm" {
		eng, engErr = storage.OpenLSM(storage.LSMOptions{
			Dir:               filepath.Join(cfg.DataDir, "engine"),
			MemtableBytes:     cfg.LSMMemtableBytes,
			CompactionTrigger: cfg.LSMCompactionTrigger,
			BloomFPRate:       cfg.LSMBloomFPRate,
			SyncWAL:           cfg.LSMSyncWAL,
			Logger:            opts.Logger,
		})
	} else {
		eng = storage.NewMemoryEngine()
	}
	if engErr != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("server: open storage engine: %w", engErr)
	}
	kvStore, err = kv.NewStoreWithEngine(eng)
	if err != nil {
		if closeEngErr := eng.Close(); closeEngErr != nil {
			opts.Logger.Error("server: close engine after store init error", "err", closeEngErr)
		}
		cleanupOnErr()
		return nil, fmt.Errorf("server: init kv store: %w", err)
	}

	var snapIdx, snapTerm uint64
	persistedIdx, _ := kvStore.PersistedApplied()
	latestSnap, snapErr := snapStore.LoadLatest()
	if snapErr == nil {
		snapIdx = latestSnap.Header.Index
		snapTerm = latestSnap.Header.Term
		if latestSnap.Header.Index > persistedIdx {
			if resErr := kvStore.RestoreAt(latestSnap.Header.Index, latestSnap.Header.Term, latestSnap.Body); resErr != nil {
				cleanupOnErr()
				return nil, fmt.Errorf("server: restore snapshot state: %w", resErr)
			}
		}
	} else if !errors.Is(snapErr, snapshot.ErrNotFound) {
		cleanupOnErr()
		return nil, fmt.Errorf("server: load latest snapshot: %w", snapErr)
	}

	hasExistingState := snapIdx > 0 || len(recState.Entries) > 0 || recState.HasHardState
	joinAsLearner := !cfg.Bootstrap && !hasExistingState && cfg.RestoreFile == ""
	members, peerAddrs := buildClusterMembers(cfg, joinAsLearner)
	if len(kvStore.Membership()) == 0 {
		kvStore.SetMembership(members)
	}

	walStorage, err := raft.NewWALStorage(w, recState, snapStore)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("server: init wal storage: %w", err)
	}
	applyCh := make(chan raft.ApplyMsg, 1024)

	clientAddrs := make(map[string]string, len(cfg.ParsedClientPeers)+len(opts.ClientAddrs))
	for _, cp := range cfg.ParsedClientPeers {
		clientAddrs[cp.ID] = cp.Addr
	}
	for k, v := range opts.ClientAddrs {
		clientAddrs[k] = v
	}

	auditLogger := opts.AuditLogger
	if auditLogger == nil {
		auditLogger = security.NewAuditLogger(opts.Logger)
	}
	var snapCtx, secCtx context.Context
	snapCtx, snapCancel = context.WithCancel(context.Background())
	secCtx, secCancel = context.WithCancel(context.Background())
	rt := &NodeRuntime{
		cfg:              cfg,
		clientAddrs:      clientAddrs,
		logger:           opts.Logger,
		clk:              opts.Clock,
		walStore:         w,
		snapStore:        snapStore,
		raftStorage:      walStorage,
		store:            kvStore,
		metricsReg:       mReg,
		applyCh:          applyCh,
		appliedIdx:       snapIdx,
		appliedTerm:      snapTerm,
		startupCommitIdx: max(recState.HardState.CommitIndex, snapIdx),
		applyWaiters:     make(map[uint64]applyWaiter),
		recentApplied:    make(map[uint64]applyOutcome),
		scanSnaps:        make(map[uint64]*scanSnapSession),
		applyStopCh:      make(chan struct{}),
		snapCtx:          snapCtx,
		snapCancel:       snapCancel,
		tokenStore:       opts.TokenStore,
		certReloader:     opts.CertReloader,
		auditLogger:      auditLogger,
		secCtx:           secCtx,
		secCancel:        secCancel,
	}
	rt.cachedRole.Store(raft.RoleFollower.String())

	// Forward peer RPCs via a deferred handler holder until Raft Node is built.
	holder := &raftHandlerHolder{}
	peerMaxMsgBytes := cfg.PeerGRPCMaxMessageBytes()
	trans, err := transport.NewGRPC(transport.GRPCOptions{
		ListenAddr:              cfg.RaftAddr,
		Peers:                   peerAddrs,
		Handler:                 holder,
		ServerCreds:             opts.PeerServerCreds,
		DialCreds:               opts.PeerDialCreds,
		MaxRecvMsgBytes:         peerMaxMsgBytes,
		MaxSendMsgBytes:         peerMaxMsgBytes,
		SnapshotProgressTimeout: cfg.SnapshotProgressTimeout,
		SnapshotInstallTimeout:  cfg.SnapshotInstallTimeout,
		SnapshotStagingDir:      filepath.Join(snapDir, "staging"),
		OnSnapshotTransferProgress: func(peerID string, offset, total uint64) {
			if total > 0 {
				mReg.SetSnapshotTransferProgress(peerID, float64(offset)/float64(total))
			}
		},
		OnSnapshotTransferDone: mReg.ObserveSnapshotTransfer,
		Logger:                 opts.Logger,
	})
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("server: create raft transport: %w", err)
	}
	rt.trans = trans

	raftRPCTimeout := cfg.RaftRPCTimeout
	if raftRPCTimeout <= 0 {
		raftRPCTimeout = config.DefaultRaftRPCTimeout
	}
	raftAppendTimeout := cfg.RaftAppendTimeout
	if raftAppendTimeout <= 0 {
		raftAppendTimeout = config.DefaultRaftAppendTimeout
	}

	raftNode, err := raft.NewNode(raft.Config{
		ID:                 cfg.NodeID,
		Peers:              members,
		HeartbeatInterval:  cfg.HeartbeatInterval,
		ElectionTimeoutMin: cfg.ElectionTimeoutMin,
		ElectionTimeoutMax: cfg.ElectionTimeoutMax,
		RPCTimeout:         raftRPCTimeout,
		AppendTimeout:      raftAppendTimeout,
		MaxAppendEntries:   cfg.MaxAppendEntries,
		MaxAppendBytes:     cfg.MaxAppendBytes,
		MaxInflightAppends: cfg.MaxInflightAppends,
		SnapshotThreshold:  cfg.SnapshotThreshold,
		Clock:              opts.Clock,
		Transport:          trans,
		Storage:            walStorage,
		ApplyCh:            applyCh,
		Logger:             opts.Logger,
		OnElection:         mReg.IncElections,
		OnElectionDuration: mReg.ObserveElectionDuration,
		OnLeaderChange: func(_ string) {
			mReg.IncLeaderChanges()
		},
		OnAppendEntriesRPC:     mReg.ObserveAppendEntries,
		OnAppendEntriesFailure: mReg.IncAppendEntriesFailure,
		OnSnapshot:             mReg.ObserveSnapshot,
	})
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("server: create raft node: %w", err)
	}
	holder.set(raftNode)
	rt.raftNode = raftNode

	adm, err := NewAdminServer(AdminOptions{
		Addr:             cfg.AdminAddr,
		Logger:           opts.Logger,
		ReadyFn:          rt.checkReady,
		MetricsHandler:   mReg.Handler(),
		TokenStore:       opts.TokenStore,
		ProtectAdminHTTP: cfg.Auth.ProtectAdminHTTP,
		CertReloader:     opts.CertReloader,
		AuditLogger:      auditLogger,
	})
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("server: create admin http server: %w", err)
	}
	rt.adminHTTP = adm

	metricsFn := opts.MetricsFn
	if metricsFn == nil {
		metricsFn = func(method string, code codes.Code, d time.Duration) {
			op := method
			if idx := strings.LastIndex(method, "/"); idx >= 0 && idx+1 < len(method) {
				op = method[idx+1:]
			}
			mReg.ObserveKVRequest(op, code.String(), d)
		}
	}

	contextAuthFn := opts.ContextAuthFn
	if contextAuthFn == nil && opts.TokenStore != nil {
		contextAuthFn = opts.TokenStore.AuthorizeContext
	}
	rateLimiter := opts.RateLimiter
	if rateLimiter == nil && cfg.Auth.RateLimitRPS > 0 {
		rateLimiter = security.NewRateLimiter(cfg.Auth.RateLimitRPS, cfg.Auth.RateLimitBurst, opts.Clock.Now)
	}
	concLimiter := opts.ConcurrencyLimiter
	if concLimiter == nil && cfg.Auth.MaxConcurrentRequests > 0 {
		concLimiter = security.NewConcurrencyLimiter(cfg.Auth.MaxConcurrentRequests)
	}

	clientMaxMsgBytes := cfg.ClientGRPCMaxMessageBytes()
	extraOpts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(clientMaxMsgBytes),
		grpc.MaxSendMsgSize(clientMaxMsgBytes),
		grpc.InitialWindowSize(4 << 20),
		grpc.InitialConnWindowSize(8 << 20),
		grpc.WriteBufferSize(256 << 10),
		grpc.ReadBufferSize(256 << 10),
	}
	if opts.ClientServerCreds != nil {
		extraOpts = append(extraOpts, grpc.Creds(opts.ClientServerCreds))
	}
	srvOpts := BuildServerOptions(InterceptorConfig{
		Logger:             opts.Logger,
		StateFn:            rt.stateForLog,
		AuthFn:             opts.AuthFn,
		ContextAuthFn:      contextAuthFn,
		RateLimiter:        rateLimiter,
		ConcurrencyLimiter: concLimiter,
		AuditLogger:        auditLogger,
		OnSecurityDenial:   mReg.IncSecurityDenial,
		MetricsFn:          metricsFn,
	}, extraOpts...)
	grpcSrv := grpc.NewServer(srvOpts...)
	raftkvv1.RegisterKVServiceServer(grpcSrv, &kvServiceServer{rt: rt})
	raftkvv1.RegisterAdminServiceServer(grpcSrv, &adminServiceServer{rt: rt})
	rt.clientSrv = grpcSrv

	return rt, nil
}

// Start opens listeners and launches background workers for Raft, state-machine
// application, peer RPCs, client/admin gRPC, and HTTP admin endpoints.
func (rt *NodeRuntime) Start() error {
	if err := rt.trans.Start(); err != nil {
		return err
	}
	if _, ok := rt.clientAddrs[rt.cfg.NodeID]; !ok {
		rt.clientAddrs[rt.cfg.NodeID] = rt.cfg.ClientAddr
	}

	lis, err := net.Listen("tcp", rt.cfg.ClientAddr)
	if err != nil {
		if stopErr := rt.trans.Stop(); stopErr != nil {
			rt.logger.Error("server: stop transport after client listen error", "err", stopErr)
		}
		return fmt.Errorf("server: listen client %s: %w", rt.cfg.ClientAddr, err)
	}
	rt.clientLis = lis
	if rt.clientAddrs[rt.cfg.NodeID] == ":0" || rt.clientAddrs[rt.cfg.NodeID] == "127.0.0.1:0" {
		rt.clientAddrs[rt.cfg.NodeID] = lis.Addr().String()
	}

	if err := rt.adminHTTP.Start(); err != nil {
		if closeErr := lis.Close(); closeErr != nil {
			rt.logger.Error("server: close client listener", "err", closeErr)
		}
		if stopErr := rt.trans.Stop(); stopErr != nil {
			rt.logger.Error("server: stop transport", "err", stopErr)
		}
		return err
	}

	rt.wg.Add(1)
	go rt.applyWorker()

	rt.wg.Add(1)
	go rt.metricsWorker()

	if rt.tokenStore != nil && rt.cfg.Auth.TokenReloadInterval > 0 {
		rt.wg.Add(1)
		go func() {
			defer rt.wg.Done()
			rt.tokenStore.Watch(rt.secCtx, rt.cfg.Auth.TokenReloadInterval)
		}()
	}
	if rt.certReloader != nil && rt.cfg.TLS.ReloadInterval > 0 {
		rt.wg.Add(1)
		go func() {
			defer rt.wg.Done()
			rt.certReloader.Watch(rt.secCtx, rt.cfg.TLS.ReloadInterval)
		}()
	}

	rt.raftNode.Start()

	rt.wg.Add(1)
	go func() {
		defer rt.wg.Done()
		if serveErr := rt.clientSrv.Serve(lis); serveErr != nil && !errors.Is(serveErr, grpc.ErrServerStopped) {
			rt.logger.Error("server: client grpc serve failed", "err", serveErr)
		}
	}()

	return nil
}

// Stop gracefully drains client RPCs, transfers leadership if leader, stops
// Raft and transport, flushes + closes WAL, and waits for all internal
// goroutines to exit. Safe to invoke multiple times.
func (rt *NodeRuntime) Stop(ctx context.Context) error {
	rt.stopOnce.Do(func() {
		rt.stopErr = rt.doStop(ctx)
	})
	return rt.stopErr
}

func (rt *NodeRuntime) doStop(ctx context.Context) error {
	rt.stopping.Store(true)
	rt.failAllWaiters(status.Error(codes.Unavailable, "server shutting down"))

	var errs []error

	// Step down cleanly before halting traffic/Raft when cluster has voting peers.
	stCtx, stCancel := context.WithTimeout(ctx, 200*time.Millisecond)
	st, stErr := rt.raftNode.Status(stCtx)
	stCancel()
	if stErr == nil && st.Role == raft.RoleLeader {
		voters := 0
		for _, m := range st.Members {
			if m.Role == snapshot.MemberVoter {
				voters++
			}
		}
		if voters > 1 {
			xferCtx, xferCancel := context.WithTimeout(ctx, 2*time.Second)
			if _, xErr := rt.raftNode.TransferLeadership(xferCtx, ""); xErr != nil {
				rt.logger.Warn("server: graceful leadership transfer incomplete",
					"term", st.Term,
					"role", st.Role.String(),
					"err", xErr,
				)
			}
			xferCancel()
		}
	}

	if rt.clientSrv != nil {
		done := make(chan struct{})
		go func() {
			rt.clientSrv.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
		case <-ctx.Done():
			rt.clientSrv.Stop()
			<-done
		}
	}

	if rt.adminHTTP != nil {
		if err := rt.adminHTTP.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}

	if rt.secCancel != nil {
		rt.secCancel()
	}
	if rt.snapCancel != nil {
		rt.snapCancel()
	}
	rt.raftNode.Stop()
	close(rt.applyStopCh)
	rt.snapWg.Wait()
	rt.wg.Wait()
	rt.releaseAllScanSnapshots()

	if err := rt.trans.Stop(); err != nil {
		errs = append(errs, err)
	}
	if err := rt.walStore.Sync(); err != nil {
		errs = append(errs, err)
	}
	if err := rt.walStore.Close(); err != nil {
		errs = append(errs, err)
	}
	if rt.store != nil {
		if err := rt.store.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

const (
	scanSnapTTL      = 60 * time.Second
	maxScanSnapshots = 64
)

type scanSnapSession struct {
	id        uint64
	readIndex uint64
	snap      storage.StorageSnapshot
	expiresAt time.Time
	mu        sync.Mutex
	released  bool
}

func (s *scanSnapSession) release() {
	s.mu.Lock()
	if s.released {
		s.mu.Unlock()
		return
	}
	s.released = true
	snap := s.snap
	s.mu.Unlock()
	if snap != nil {
		if err := snap.Release(); err != nil {
			return
		}
	}
}

func (rt *NodeRuntime) createScanSnapshot(ctx context.Context) (*scanSnapSession, error) {
	if rt.stopping.Load() {
		return nil, status.Error(codes.Unavailable, "server shutting down")
	}
	readIdx, err := rt.raftNode.ReadIndex(ctx)
	if err != nil {
		return nil, rt.mapRaftError(ctx, err)
	}
	if err := rt.waitApplied(ctx, readIdx); err != nil {
		return nil, err
	}

	rt.applyExecMu.Lock()
	engSnap, snapErr := rt.store.Engine().Snapshot()
	rt.mu.Lock()
	capturedIdx := max(readIdx, rt.appliedIdx)
	rt.mu.Unlock()
	rt.applyExecMu.Unlock()
	if snapErr != nil {
		return nil, status.Errorf(codes.Internal, "create scan snapshot: %v", snapErr)
	}

	now := rt.clk.Now()
	rt.scanSnapMu.Lock()
	defer rt.scanSnapMu.Unlock()
	if rt.scanSnaps == nil {
		rt.scanSnaps = make(map[uint64]*scanSnapSession)
	}
	rt.evictExpiredScanSnapshotsLocked(now)
	for len(rt.scanSnaps) >= maxScanSnapshots {
		var oldestID uint64
		var oldestExp time.Time
		first := true
		for id, sess := range rt.scanSnaps {
			if first || sess.expiresAt.Before(oldestExp) {
				oldestID = id
				oldestExp = sess.expiresAt
				first = false
			}
		}
		if sess, ok := rt.scanSnaps[oldestID]; ok {
			delete(rt.scanSnaps, oldestID)
			sess.release()
		} else {
			break
		}
	}
	rt.nextScanSnapID++
	sess := &scanSnapSession{
		id:        rt.nextScanSnapID,
		readIndex: capturedIdx,
		snap:      engSnap,
		expiresAt: now.Add(scanSnapTTL),
	}
	rt.scanSnaps[sess.id] = sess
	return sess, nil
}

func (rt *NodeRuntime) getScanSnapshot(id uint64) (*scanSnapSession, bool) {
	now := rt.clk.Now()
	rt.scanSnapMu.Lock()
	defer rt.scanSnapMu.Unlock()
	rt.evictExpiredScanSnapshotsLocked(now)
	sess, ok := rt.scanSnaps[id]
	if !ok {
		return nil, false
	}
	sess.expiresAt = now.Add(scanSnapTTL)
	return sess, true
}

func (rt *NodeRuntime) releaseScanSnapshot(id uint64) {
	rt.scanSnapMu.Lock()
	sess, ok := rt.scanSnaps[id]
	if ok {
		delete(rt.scanSnaps, id)
	}
	rt.scanSnapMu.Unlock()
	if ok {
		sess.release()
	}
}

func (rt *NodeRuntime) evictExpiredScanSnapshotsLocked(now time.Time) {
	for id, sess := range rt.scanSnaps {
		if now.After(sess.expiresAt) {
			delete(rt.scanSnaps, id)
			sess.release()
		}
	}
}

func (rt *NodeRuntime) releaseAllScanSnapshots() {
	rt.scanSnapMu.Lock()
	all := make([]*scanSnapSession, 0, len(rt.scanSnaps))
	for id, sess := range rt.scanSnaps {
		delete(rt.scanSnaps, id)
		all = append(all, sess)
	}
	rt.scanSnapMu.Unlock()
	for _, sess := range all {
		sess.release()
	}
}

// Metrics returns the node's Prometheus metrics registry.
func (rt *NodeRuntime) Metrics() *metrics.Registry {
	return rt.metricsReg
}

// ClientAddr returns the bound client/admin gRPC address.
func (rt *NodeRuntime) ClientAddr() string {
	if rt.clientLis != nil {
		return rt.clientLis.Addr().String()
	}
	return rt.cfg.ClientAddr
}

// RaftAddr returns the bound peer Raft gRPC address.
func (rt *NodeRuntime) RaftAddr() string {
	if addr := rt.trans.Addr(); addr != "" {
		return addr
	}
	return rt.cfg.RaftAddr
}

// AdminAddr returns the bound HTTP admin address.
func (rt *NodeRuntime) AdminAddr() string {
	return rt.adminHTTP.Addr()
}

// Store returns the underlying KV state machine (intended for diagnostics/tests).
func (rt *NodeRuntime) Store() *kv.Store {
	return rt.store
}

// RaftNode returns the underlying Raft node.
func (rt *NodeRuntime) RaftNode() *raft.Node {
	return rt.raftNode
}

// AppliedIndex returns the highest Raft log index applied to the KV state machine.
func (rt *NodeRuntime) AppliedIndex() uint64 {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.appliedIdx
}

func (rt *NodeRuntime) stateForLog() (uint64, string) {
	role, ok := rt.cachedRole.Load().(string)
	if !ok || role == "" {
		role = "unknown"
	}
	return rt.cachedTerm.Load(), role
}

func (rt *NodeRuntime) checkReady() (bool, string) {
	if rt.stopping.Load() {
		return false, "shutting down"
	}
	if fatalErr := rt.raftNode.FatalError(); fatalErr != nil {
		return false, fatalErr.Error()
	}
	if sErrPtr := rt.storageErr.Load(); sErrPtr != nil {
		return false, (*sErrPtr).Error()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	st, err := rt.raftNode.Status(ctx)
	if err != nil {
		return false, err.Error()
	}
	rt.cachedTerm.Store(st.Term)
	rt.cachedRole.Store(st.Role.String())

	if st.LeaderID == "" {
		return false, "no known leader"
	}
	rt.mu.Lock()
	applied := rt.appliedIdx
	rt.mu.Unlock()
	if applied < rt.startupCommitIdx {
		return false, fmt.Sprintf("replaying startup state (%d/%d)", applied, rt.startupCommitIdx)
	}
	return true, ""
}

func (rt *NodeRuntime) applyWorker() {
	defer rt.wg.Done()
	for {
		select {
		case <-rt.applyStopCh:
			return
		case msg := <-rt.applyCh:
			rt.handleApplyMsg(msg)
		}
	}
}

func (rt *NodeRuntime) metricsWorker() {
	defer rt.wg.Done()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		rt.publishMetrics()
		select {
		case <-rt.applyStopCh:
			return
		case <-ticker.C:
		}
	}
}

func (rt *NodeRuntime) publishMetrics() {
	if rt.metricsReg == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	st, err := rt.raftNode.Status(ctx)
	cancel()
	if err != nil {
		return
	}
	rt.cachedTerm.Store(st.Term)
	rt.cachedRole.Store(st.Role.String())

	rt.metricsReg.SetTerm(st.Term)
	rt.metricsReg.SetRole(st.Role.String())
	rt.metricsReg.SetCommitIndex(st.CommitIndex)
	rt.metricsReg.SetAppliedIndex(st.LastApplied)
	rt.metricsReg.SetIndexLags(st.LastLogIndex, st.CommitIndex, st.LastApplied)
	rt.metricsReg.SetKVKeys(rt.store.Len())
	rt.metricsReg.UpdateStorageStats(rt.store.Stats())
	if st.Role == raft.RoleLeader {
		for _, m := range st.Members {
			if m.ID == st.ID {
				continue
			}
			var lag uint64
			if st.LastLogIndex > st.MatchIndex[m.ID] {
				lag = st.LastLogIndex - st.MatchIndex[m.ID]
			}
			rt.metricsReg.SetPeerReplicationLag(m.ID, lag)
		}
	}
}

// captureStoreSnapshot captures the KV state machine view, membership, and
// applied (index, term) atomically under applyExecMu -> mu, then releases all
// runtime locks before encoding snapshot bytes.
func (rt *NodeRuntime) captureStoreSnapshot() (idx uint64, term uint64, members []snapshot.Member, body []byte, retErr error) {
	rt.applyExecMu.Lock()
	imm, err := rt.store.CaptureImmutableSnapshot()
	if err != nil {
		rt.applyExecMu.Unlock()
		return 0, 0, nil, nil, err
	}
	members = rt.store.Membership()

	rt.mu.Lock()
	idx = rt.appliedIdx
	term = rt.appliedTerm
	rt.mu.Unlock()
	rt.applyExecMu.Unlock()

	defer func() {
		retErr = errors.Join(retErr, imm.Release())
	}()
	body, err = imm.Encode()
	if err != nil {
		return 0, 0, nil, nil, err
	}
	if rt.metricsReg != nil {
		rt.metricsReg.SetSnapshotSize(int64(len(body)))
	}
	return idx, term, members, body, nil
}

func (rt *NodeRuntime) consistentBackupSnapshot(ctx context.Context) (snapshot.Snapshot, error) {
	if _, err := rt.raftNode.Status(ctx); err != nil {
		return snapshot.Snapshot{}, rt.mapRaftError(ctx, err)
	}
	idx, term, members, body, err := rt.captureStoreSnapshot()
	if err != nil {
		return snapshot.Snapshot{}, status.Errorf(codes.Internal, "encode backup state: %v", err)
	}
	return snapshot.Snapshot{
		Header: snapshot.Header{
			Index:      idx,
			Term:       term,
			Membership: members,
		},
		Body: body,
	}, nil
}

func (rt *NodeRuntime) handleApplyMsg(msg raft.ApplyMsg) {
	if msg.SnapshotValid {
		// Hold applyExecMu across stale check, store.Restore, and appliedIdx update
		// so captureStoreSnapshot never observes pre-restore data with post-restore index
		// or vice versa. Lock order is always applyExecMu -> mu.
		rt.applyExecMu.Lock()
		rt.mu.Lock()
		stale := msg.Snapshot.Header.Index <= rt.appliedIdx
		rt.mu.Unlock()
		if stale {
			rt.applyExecMu.Unlock()
			return
		}
		err := rt.store.RestoreAt(msg.Snapshot.Header.Index, msg.Snapshot.Header.Term, msg.Snapshot.Body)
		if err != nil {
			rt.applyExecMu.Unlock()
			rt.logger.Error("server: failed to apply incoming snapshot", "index", msg.Snapshot.Header.Index, "err", err)
			return
		}
		rt.cachedTerm.Store(msg.Snapshot.Header.Term)

		rt.mu.Lock()
		rt.appliedIdx = msg.Snapshot.Header.Index
		rt.appliedTerm = msg.Snapshot.Header.Term
		rt.sinceSnap = 0
		for idx, w := range rt.applyWaiters {
			if idx <= rt.appliedIdx {
				delete(rt.applyWaiters, idx)
				w.ch <- applyOutcome{err: status.Error(codes.Unavailable, "state superseded by snapshot")}
			}
		}
		rt.notifyReadBarriersLocked()
		rt.mu.Unlock()
		rt.applyExecMu.Unlock()
		return
	}

	if !msg.CommandValid {
		return
	}
	rt.cachedTerm.Store(msg.CommandTerm)

	var (
		res      kv.ApplyResult
		applyErr error
	)
	// Hold applyExecMu until appliedIdx/appliedTerm (and any periodic snapshot capture)
	// finish updating under mu, preventing any gap between store mutation and appliedIdx.
	rt.applyExecMu.Lock()
	persistedIdx, _ := rt.store.PersistedApplied()
	switch {
	case msg.CommandIndex <= persistedIdx:
		// Engine already persisted this Raft index (and its dedup update) prior to crash.
		res = kv.ApplyResult{ErrCode: kv.ErrCodeOK}
	case msg.CommandKind == wal.EntryNormal && len(msg.Command) > 0:
		cmd, err := kv.DecodeCommand(msg.Command)
		if err != nil {
			rt.logger.Error("server: decode committed command failed", "index", msg.CommandIndex, "err", err)
			res = kv.ApplyResult{ErrCode: kv.ErrCodeInvalidArg}
		} else {
			res, applyErr = rt.store.ApplyAt(msg.CommandIndex, msg.CommandTerm, cmd)
		}
	case msg.CommandKind == wal.EntryConfigChange:
		var updatedMembers []snapshot.Member
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		if st, stErr := rt.raftNode.Status(ctx); stErr == nil {
			updatedMembers = st.Members
		}
		cancel()
		applyErr = rt.store.RecordApplied(msg.CommandIndex, msg.CommandTerm, updatedMembers)
	default:
		applyErr = rt.store.RecordApplied(msg.CommandIndex, msg.CommandTerm, nil)
	}

	if applyErr != nil {
		rt.storageErr.Store(&applyErr)
		rt.mu.Lock()
		if w, ok := rt.applyWaiters[msg.CommandIndex]; ok {
			delete(rt.applyWaiters, msg.CommandIndex)
			w.ch <- applyOutcome{err: status.Error(codes.DataLoss, applyErr.Error())}
		}
		rt.mu.Unlock()
		rt.applyExecMu.Unlock()
		rt.logger.Error("server: persistent storage apply failed", "index", msg.CommandIndex, "err", applyErr)
		return
	}

	rt.mu.Lock()
	rt.appliedIdx = msg.CommandIndex
	rt.appliedTerm = msg.CommandTerm
	rt.sinceSnap++
	if w, ok := rt.applyWaiters[msg.CommandIndex]; ok {
		delete(rt.applyWaiters, msg.CommandIndex)
		w.ch <- applyOutcome{term: msg.CommandTerm, res: res}
	} else {
		rt.recordRecentOutcomeLocked(msg.CommandIndex, applyOutcome{term: msg.CommandTerm, res: res})
	}
	rt.notifyReadBarriersLocked()
	takeSnap := rt.cfg.SnapshotThreshold > 0 && rt.sinceSnap >= rt.cfg.SnapshotThreshold
	if takeSnap {
		rt.sinceSnap = 0
	}
	rt.mu.Unlock()

	var (
		immSnap *kv.ImmutableSnapshot
		snapErr error
	)
	if takeSnap && rt.periodicSnapRunning.CompareAndSwap(false, true) {
		immSnap, snapErr = rt.store.CaptureImmutableSnapshot()
		if snapErr != nil {
			rt.periodicSnapRunning.Store(false)
		}
	}
	rt.applyExecMu.Unlock()

	if snapErr != nil {
		rt.logger.Error("server: capture immutable snapshot failed", "index", msg.CommandIndex, "err", snapErr)
		return
	}
	if immSnap != nil {
		snapIdx := msg.CommandIndex
		rt.snapWg.Add(1)
		go func() {
			defer rt.snapWg.Done()
			defer rt.periodicSnapRunning.Store(false)

			body, encErr := immSnap.Encode()
			relErr := immSnap.Release()
			if encErr != nil || relErr != nil {
				rt.logger.Error("server: encode background snapshot failed", "index", snapIdx, "err", errors.Join(encErr, relErr))
				return
			}
			snapCtx := rt.snapCtx
			if snapCtx == nil {
				snapCtx = context.Background()
			}
			if rt.stopping.Load() || snapCtx.Err() != nil {
				return
			}

			ctx, cancel := context.WithTimeout(snapCtx, 10*time.Second)
			defer cancel()
			if err := rt.raftNode.Snapshot(ctx, snapIdx, body); err != nil {
				switch {
				case errors.Is(err, raft.ErrSnapshotDeferred), errors.Is(err, raft.ErrSnapshotInProgress):
					rt.logger.Info("server: skipped periodic raft snapshot", "index", snapIdx, "reason", err)
				case errors.Is(err, context.Canceled), errors.Is(err, raft.ErrNodeStopped):
					// Shutdown or cancellation in progress.
				default:
					rt.logger.Warn("server: periodic raft snapshot failed", "index", snapIdx, "err", err)
				}
				return
			}
			if rt.metricsReg != nil {
				rt.metricsReg.SetSnapshotSize(int64(len(body)))
			}
		}()
	}
}

func (rt *NodeRuntime) recordRecentOutcomeLocked(idx uint64, out applyOutcome) {
	if _, exists := rt.recentApplied[idx]; !exists {
		rt.recentOrder = append(rt.recentOrder, idx)
	}
	rt.recentApplied[idx] = out
	for len(rt.recentOrder) > recentAppliedWindow {
		oldest := rt.recentOrder[0]
		rt.recentOrder = rt.recentOrder[1:]
		delete(rt.recentApplied, oldest)
	}
}

func (rt *NodeRuntime) notifyReadBarriersLocked() {
	kept := rt.readBarriers[:0]
	for _, rb := range rt.readBarriers {
		if rt.appliedIdx >= rb.target {
			close(rb.ch)
			continue
		}
		kept = append(kept, rb)
	}
	rt.readBarriers = kept
}

func (rt *NodeRuntime) failAllWaiters(err error) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	for idx, w := range rt.applyWaiters {
		delete(rt.applyWaiters, idx)
		w.ch <- applyOutcome{err: err}
	}
}

func (rt *NodeRuntime) proposeAndApply(ctx context.Context, cmd kv.Command) (kv.ApplyResult, error) {
	if rt.stopping.Load() {
		return kv.ApplyResult{}, status.Error(codes.Unavailable, "server shutting down")
	}
	cmd.TimestampUnixNano = rt.clk.Now().UnixNano()
	encoded, err := kv.EncodeCommand(cmd)
	if err != nil {
		return kv.ApplyResult{}, status.Errorf(codes.InvalidArgument, "encode command: %v", err)
	}

	idx, term, err := rt.raftNode.Propose(ctx, wal.EntryNormal, encoded)
	if err != nil {
		return kv.ApplyResult{}, rt.mapRaftError(ctx, err)
	}

	rt.mu.Lock()
	if out, ok := rt.recentApplied[idx]; ok {
		delete(rt.recentApplied, idx)
		rt.mu.Unlock()
		return out.res, out.err
	}
	if idx <= rt.appliedIdx {
		rt.mu.Unlock()
		return kv.ApplyResult{}, status.Error(codes.Unavailable, "applied state unavailable")
	}
	ch := make(chan applyOutcome, 1)
	rt.applyWaiters[idx] = applyWaiter{term: term, ch: ch}
	rt.mu.Unlock()

	select {
	case out := <-ch:
		if out.err != nil {
			return kv.ApplyResult{}, out.err
		}
		if out.term != term {
			return kv.ApplyResult{}, rt.mapRaftError(ctx, raft.ErrLeadershipLost)
		}
		return out.res, nil
	case <-ctx.Done():
		rt.mu.Lock()
		delete(rt.applyWaiters, idx)
		rt.mu.Unlock()
		return kv.ApplyResult{}, rt.mapRaftError(ctx, ctx.Err())
	case <-rt.applyStopCh:
		return kv.ApplyResult{}, status.Error(codes.Unavailable, "server shutting down")
	}
}

func (rt *NodeRuntime) waitApplied(ctx context.Context, targetIdx uint64) error {
	if rt.stopping.Load() {
		return status.Error(codes.Unavailable, "server shutting down")
	}
	rt.mu.Lock()
	if rt.appliedIdx >= targetIdx {
		rt.mu.Unlock()
		return nil
	}
	rb := &readBarrier{
		target: targetIdx,
		ch:     make(chan struct{}),
	}
	rt.readBarriers = append(rt.readBarriers, rb)
	rt.mu.Unlock()

	select {
	case <-rb.ch:
		return nil
	case <-ctx.Done():
		return rt.mapRaftError(ctx, ctx.Err())
	case <-rt.applyStopCh:
		return status.Error(codes.Unavailable, "server shutting down")
	}
}

func (rt *NodeRuntime) mapRaftError(_ context.Context, err error) error {
	switch {
	case errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrLeadershipLost), errors.Is(err, raft.ErrTransferringLeadership), errors.Is(err, raft.ErrConfigChangePending), errors.Is(err, raft.ErrNoCurrentTermCommit):
		hint := &raftkvv1.LeaderHint{}
		stCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		st, stErr := rt.raftNode.Status(stCtx)
		cancel()
		if stErr == nil {
			rt.cachedTerm.Store(st.Term)
			rt.cachedRole.Store(st.Role.String())
			hint.LeaderId = st.LeaderID
			hint.LeaderClientAddr = rt.clientAddrs[st.LeaderID]
		}
		gSt := status.New(codes.FailedPrecondition, err.Error())
		withDetails, detErr := gSt.WithDetails(hint)
		if detErr == nil {
			return withDetails.Err()
		}
		return gSt.Err()
	case errors.Is(err, raft.ErrMemberExists), errors.Is(err, raft.ErrMemberNotFound), errors.Is(err, raft.ErrRemoveLastVoter), errors.Is(err, raft.ErrInvalidTransferTarget):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, raft.ErrSnapshotDeferred), errors.Is(err, raft.ErrSnapshotInProgress):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, raft.ErrStorageFailure):
		return status.Error(codes.DataLoss, err.Error())
	case errors.Is(err, raft.ErrNodeStopped):
		return status.Error(codes.Unavailable, "raft node stopped")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

func buildClusterMembers(cfg config.Config, joinAsLearner bool) ([]snapshot.Member, map[string]string) {
	members := make([]snapshot.Member, 0, len(cfg.ParsedPeers)+1)
	peerAddrs := make(map[string]string, len(cfg.ParsedPeers))
	hasSelf := false
	for _, p := range cfg.ParsedPeers {
		role := snapshot.MemberVoter
		if joinAsLearner && p.ID == cfg.NodeID {
			role = snapshot.MemberLearner
		}
		members = append(members, snapshot.Member{
			ID:       p.ID,
			RaftAddr: p.Addr,
			Role:     role,
		})
		if p.ID == cfg.NodeID {
			hasSelf = true
			continue
		}
		peerAddrs[p.ID] = p.Addr
	}
	if !hasSelf {
		role := snapshot.MemberVoter
		if joinAsLearner {
			role = snapshot.MemberLearner
		}
		members = append(members, snapshot.Member{
			ID:       cfg.NodeID,
			RaftAddr: cfg.RaftAddr,
			Role:     role,
		})
	}
	return members, peerAddrs
}

type raftHandlerHolder struct {
	mu sync.RWMutex
	h  transport.Handler
}

func (r *raftHandlerHolder) set(h transport.Handler) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.h = h
}

func (r *raftHandlerHolder) get() (transport.Handler, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.h == nil {
		return nil, status.Error(codes.Unavailable, "raft node starting")
	}
	return r.h, nil
}

func (r *raftHandlerHolder) HandleRequestVote(ctx context.Context, req *raftkvv1.RequestVoteRequest) (*raftkvv1.RequestVoteResponse, error) {
	h, err := r.get()
	if err != nil {
		return nil, err
	}
	return h.HandleRequestVote(ctx, req)
}

func (r *raftHandlerHolder) HandlePreVote(ctx context.Context, req *raftkvv1.PreVoteRequest) (*raftkvv1.PreVoteResponse, error) {
	h, err := r.get()
	if err != nil {
		return nil, err
	}
	return h.HandlePreVote(ctx, req)
}

func (r *raftHandlerHolder) HandleAppendEntries(ctx context.Context, req *raftkvv1.AppendEntriesRequest) (*raftkvv1.AppendEntriesResponse, error) {
	h, err := r.get()
	if err != nil {
		return nil, err
	}
	return h.HandleAppendEntries(ctx, req)
}

func (r *raftHandlerHolder) HandleInstallSnapshot(ctx context.Context, req *raftkvv1.InstallSnapshotRequest) (*raftkvv1.InstallSnapshotResponse, error) {
	h, err := r.get()
	if err != nil {
		return nil, err
	}
	return h.HandleInstallSnapshot(ctx, req)
}

func (r *raftHandlerHolder) HandleTimeoutNow(ctx context.Context, req *raftkvv1.TimeoutNowRequest) (*raftkvv1.TimeoutNowResponse, error) {
	h, err := r.get()
	if err != nil {
		return nil, err
	}
	return h.HandleTimeoutNow(ctx, req)
}
