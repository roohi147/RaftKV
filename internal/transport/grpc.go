package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
)

const (
	maxStreamSnapshotBytes         = 512 * 1024 * 1024 // 512 MiB
	defaultSnapshotProgressTimeout = 10 * time.Second
	defaultSnapshotInstallTimeout  = 60 * time.Second
)

// GRPCOptions configures a gRPC-backed Raft Transport.
type GRPCOptions struct {
	ListenAddr              string
	Peers                   map[string]string
	Handler                 Handler
	ServerCreds             credentials.TransportCredentials
	DialCreds               credentials.TransportCredentials
	MaxRecvMsgBytes         int
	MaxSendMsgBytes         int
	SnapshotProgressTimeout time.Duration
	SnapshotInstallTimeout  time.Duration
	Logger                  *slog.Logger
}

// GRPCTransport implements Transport over gRPC with client-streaming InstallSnapshot.
type GRPCTransport struct {
	raftkvv1.UnimplementedRaftServiceServer

	opts         GRPCOptions
	maxSnapBytes int // defaults to maxStreamSnapshotBytes (512 MiB); overridden only in tests

	mu      sync.RWMutex
	peers   map[string]string
	conns   map[string]*grpc.ClientConn
	clients map[string]raftkvv1.RaftServiceClient
	stopped bool

	lis    net.Listener
	server *grpc.Server
	wg     sync.WaitGroup
}

// NewGRPC creates a new GRPCTransport. Call Start() to begin serving RPCs.
func NewGRPC(opts GRPCOptions) (*GRPCTransport, error) {
	if opts.ListenAddr == "" {
		return nil, errors.New("transport: ListenAddr is required")
	}
	if opts.Handler == nil {
		return nil, errors.New("transport: Handler is required")
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.SnapshotProgressTimeout <= 0 {
		opts.SnapshotProgressTimeout = defaultSnapshotProgressTimeout
	}
	if opts.SnapshotInstallTimeout <= 0 {
		opts.SnapshotInstallTimeout = defaultSnapshotInstallTimeout
	}
	peersCopy := make(map[string]string, len(opts.Peers))
	for k, v := range opts.Peers {
		peersCopy[k] = v
	}
	return &GRPCTransport{
		opts:         opts,
		maxSnapBytes: maxStreamSnapshotBytes,
		peers:        peersCopy,
		conns:        make(map[string]*grpc.ClientConn),
		clients:      make(map[string]raftkvv1.RaftServiceClient),
	}, nil
}

// Start binds the TCP listener and begins serving RaftService RPCs.
func (g *GRPCTransport) Start() error {
	lis, err := net.Listen("tcp", g.opts.ListenAddr)
	if err != nil {
		return fmt.Errorf("transport: listen %s: %w", g.opts.ListenAddr, err)
	}

	var srvOpts []grpc.ServerOption
	if g.opts.ServerCreds != nil {
		srvOpts = append(srvOpts, grpc.Creds(g.opts.ServerCreds))
	}
	if g.opts.MaxRecvMsgBytes > 0 {
		srvOpts = append(srvOpts, grpc.MaxRecvMsgSize(g.opts.MaxRecvMsgBytes))
	}
	if g.opts.MaxSendMsgBytes > 0 {
		srvOpts = append(srvOpts, grpc.MaxSendMsgSize(g.opts.MaxSendMsgBytes))
	}
	srv := grpc.NewServer(srvOpts...)
	raftkvv1.RegisterRaftServiceServer(srv, g)

	g.mu.Lock()
	g.lis = lis
	g.server = srv
	g.stopped = false
	g.mu.Unlock()

	g.wg.Add(1)
	go func() {
		defer g.wg.Done()
		if err := srv.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			return
		}
	}()
	return nil
}

// Addr returns the bound listener address, or "" if not started.
func (g *GRPCTransport) Addr() string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if g.lis == nil {
		return ""
	}
	return g.lis.Addr().String()
}

// Stop gracefully stops the gRPC server, closes peer connections, and waits for serve exit.
func (g *GRPCTransport) Stop() error {
	g.mu.Lock()
	if g.stopped {
		g.mu.Unlock()
		return nil
	}
	g.stopped = true
	srv := g.server
	conns := make([]*grpc.ClientConn, 0, len(g.conns))
	for id, c := range g.conns {
		conns = append(conns, c)
		delete(g.conns, id)
		delete(g.clients, id)
	}
	g.mu.Unlock()

	if srv != nil {
		srv.GracefulStop()
	}
	g.wg.Wait()

	var closeErr error
	for _, c := range conns {
		if err := c.Close(); err != nil {
			closeErr = errors.Join(closeErr, err)
		}
	}
	return closeErr
}

// AddPeer registers or updates a peer's gRPC address.
func (g *GRPCTransport) AddPeer(id, addr string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if oldAddr, ok := g.peers[id]; ok && oldAddr == addr {
		return
	}
	g.peers[id] = addr
	if conn, ok := g.conns[id]; ok {
		if err := conn.Close(); err != nil {
			// Connection already tearing down; drop cached client reference.
			delete(g.conns, id)
			delete(g.clients, id)
			return
		}
		delete(g.conns, id)
		delete(g.clients, id)
	}
}

// RemovePeer removes a peer and closes any cached client connection.
func (g *GRPCTransport) RemovePeer(id string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.peers, id)
	if conn, ok := g.conns[id]; ok {
		if err := conn.Close(); err != nil {
			delete(g.conns, id)
			delete(g.clients, id)
			return
		}
		delete(g.conns, id)
		delete(g.clients, id)
	}
}

func (g *GRPCTransport) getClient(peerID string) (raftkvv1.RaftServiceClient, error) {
	g.mu.RLock()
	if g.stopped {
		g.mu.RUnlock()
		return nil, ErrTransportStopped
	}
	if cl, ok := g.clients[peerID]; ok {
		g.mu.RUnlock()
		return cl, nil
	}
	addr, ok := g.peers[peerID]
	g.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrPeerNotFound, peerID)
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopped {
		return nil, ErrTransportStopped
	}
	if cl, ok := g.clients[peerID]; ok {
		return cl, nil
	}
	creds := g.opts.DialCreds
	if creds == nil {
		creds = insecure.NewCredentials()
	}
	dialOpts := []grpc.DialOption{grpc.WithTransportCredentials(creds)}
	var callOpts []grpc.CallOption
	if g.opts.MaxRecvMsgBytes > 0 {
		callOpts = append(callOpts, grpc.MaxCallRecvMsgSize(g.opts.MaxRecvMsgBytes))
	}
	if g.opts.MaxSendMsgBytes > 0 {
		callOpts = append(callOpts, grpc.MaxCallSendMsgSize(g.opts.MaxSendMsgBytes))
	}
	if len(callOpts) > 0 {
		dialOpts = append(dialOpts, grpc.WithDefaultCallOptions(callOpts...))
	}
	conn, err := grpc.NewClient(addr, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("transport: dial peer %s (%s): %w", peerID, addr, err)
	}
	cl := raftkvv1.NewRaftServiceClient(conn)
	g.conns[peerID] = conn
	g.clients[peerID] = cl
	return cl, nil
}

// SendRequestVote sends a RequestVote RPC to peerID.
func (g *GRPCTransport) SendRequestVote(ctx context.Context, peerID string, req *raftkvv1.RequestVoteRequest) (*raftkvv1.RequestVoteResponse, error) {
	cl, err := g.getClient(peerID)
	if err != nil {
		return nil, err
	}
	return cl.RequestVote(ctx, req)
}

// SendPreVote sends a PreVote RPC to peerID.
func (g *GRPCTransport) SendPreVote(ctx context.Context, peerID string, req *raftkvv1.PreVoteRequest) (*raftkvv1.PreVoteResponse, error) {
	cl, err := g.getClient(peerID)
	if err != nil {
		return nil, err
	}
	return cl.PreVote(ctx, req)
}

// SendAppendEntries sends an AppendEntries RPC to peerID.
func (g *GRPCTransport) SendAppendEntries(ctx context.Context, peerID string, req *raftkvv1.AppendEntriesRequest) (*raftkvv1.AppendEntriesResponse, error) {
	cl, err := g.getClient(peerID)
	if err != nil {
		return nil, err
	}
	return cl.AppendEntries(ctx, req)
}

// SendInstallSnapshot streams req.Data to peerID in InstallSnapshotChunkSize (1 MiB) chunks,
// cancelling if chunk progress stalls beyond SnapshotProgressTimeout or if follower installation
// exceeds SnapshotInstallTimeout after the final chunk.
func (g *GRPCTransport) SendInstallSnapshot(ctx context.Context, peerID string, req *raftkvv1.InstallSnapshotRequest) (*raftkvv1.InstallSnapshotResponse, error) {
	data := req.GetData()
	total := len(data)
	maxBytes := g.maxSnapBytes
	if maxBytes <= 0 {
		maxBytes = maxStreamSnapshotBytes
	}
	if total > maxBytes {
		g.opts.Logger.Error("transport: snapshot exceeds 512 MiB stream limit",
			"peer", peerID,
			"snapshot_index", req.GetLastIncludedIndex(),
			"size_bytes", total,
			"max_bytes", maxBytes,
		)
		return nil, status.Errorf(codes.InvalidArgument, "snapshot size %d exceeds max %d", total, maxBytes)
	}

	cl, err := g.getClient(peerID)
	if err != nil {
		return nil, err
	}

	streamCtx, cancelStream := context.WithCancel(ctx)
	progressCh := make(chan struct{}, 1)
	installPhaseCh := make(chan struct{})
	watchdogDone := make(chan struct{})
	go func() {
		defer close(watchdogDone)
		timer := time.NewTimer(g.opts.SnapshotProgressTimeout)
		defer timer.Stop()
		inInstallPhase := false
		for {
			select {
			case <-streamCtx.Done():
				return
			case <-progressCh:
				if !inInstallPhase {
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					timer.Reset(g.opts.SnapshotProgressTimeout)
				}
			case <-installPhaseCh:
				if !inInstallPhase {
					inInstallPhase = true
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					timer.Reset(g.opts.SnapshotInstallTimeout)
				}
			case <-timer.C:
				cancelStream()
				return
			}
		}
	}()
	defer func() {
		cancelStream()
		<-watchdogDone
	}()

	stream, err := cl.InstallSnapshot(streamCtx)
	if err != nil {
		return nil, err
	}

	notifyProgress := func() {
		select {
		case progressCh <- struct{}{}:
		default:
		}
	}

	if total == 0 {
		if serr := stream.Send(&raftkvv1.InstallSnapshotRequest{
			Term:              req.GetTerm(),
			LeaderId:          req.GetLeaderId(),
			LastIncludedIndex: req.GetLastIncludedIndex(),
			LastIncludedTerm:  req.GetLastIncludedTerm(),
			Membership:        req.GetMembership(),
			Offset:            0,
			Data:              nil,
			Done:              true,
		}); serr != nil {
			if errors.Is(serr, io.EOF) {
				close(installPhaseCh)
				return stream.CloseAndRecv()
			}
			return nil, serr
		}
		close(installPhaseCh)
		return stream.CloseAndRecv()
	}

	for offset := 0; offset < total; offset += InstallSnapshotChunkSize {
		end := offset + InstallSnapshotChunkSize
		if end > total {
			end = total
		}
		chunk := &raftkvv1.InstallSnapshotRequest{
			Term:              req.GetTerm(),
			LeaderId:          req.GetLeaderId(),
			LastIncludedIndex: req.GetLastIncludedIndex(),
			LastIncludedTerm:  req.GetLastIncludedTerm(),
			Offset:            uint64(offset), //nolint:gosec // offset >= 0
			Data:              data[offset:end],
			Done:              end == total,
		}
		if offset == 0 {
			chunk.Membership = req.GetMembership()
		}
		if serr := stream.Send(chunk); serr != nil {
			if errors.Is(serr, io.EOF) {
				close(installPhaseCh)
				return stream.CloseAndRecv()
			}
			return nil, serr
		}
		notifyProgress()
	}
	close(installPhaseCh)
	return stream.CloseAndRecv()
}

// SendTimeoutNow sends a TimeoutNow RPC to peerID.
func (g *GRPCTransport) SendTimeoutNow(ctx context.Context, peerID string, req *raftkvv1.TimeoutNowRequest) (*raftkvv1.TimeoutNowResponse, error) {
	cl, err := g.getClient(peerID)
	if err != nil {
		return nil, err
	}
	return cl.TimeoutNow(ctx, req)
}

// RequestVote implements raftkvv1.RaftServiceServer.
func (g *GRPCTransport) RequestVote(ctx context.Context, req *raftkvv1.RequestVoteRequest) (*raftkvv1.RequestVoteResponse, error) {
	return g.opts.Handler.HandleRequestVote(ctx, req)
}

// PreVote implements raftkvv1.RaftServiceServer.
func (g *GRPCTransport) PreVote(ctx context.Context, req *raftkvv1.PreVoteRequest) (*raftkvv1.PreVoteResponse, error) {
	return g.opts.Handler.HandlePreVote(ctx, req)
}

// AppendEntries implements raftkvv1.RaftServiceServer.
func (g *GRPCTransport) AppendEntries(ctx context.Context, req *raftkvv1.AppendEntriesRequest) (*raftkvv1.AppendEntriesResponse, error) {
	return g.opts.Handler.HandleAppendEntries(ctx, req)
}

// InstallSnapshot implements client-streaming raftkvv1.RaftServiceServer.
func (g *GRPCTransport) InstallSnapshot(stream grpc.ClientStreamingServer[raftkvv1.InstallSnapshotRequest, raftkvv1.InstallSnapshotResponse]) error {
	var (
		first      *raftkvv1.InstallSnapshotRequest
		chunks     [][]byte
		totalBytes int
	)

	for {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if first == nil {
			first = chunk
		}
		if totalBytes < 0 || chunk.GetOffset() != uint64(totalBytes) { //nolint:gosec // totalBytes is non-negative accumulator
			return status.Errorf(codes.InvalidArgument, "unexpected snapshot chunk offset %d (expected %d)", chunk.GetOffset(), totalBytes)
		}
		maxRecvBytes := g.maxSnapBytes
		if maxRecvBytes <= 0 {
			maxRecvBytes = maxStreamSnapshotBytes
		}
		if totalBytes+len(chunk.GetData()) > maxRecvBytes {
			g.opts.Logger.Error("transport: incoming snapshot exceeds 512 MiB stream limit",
				"snapshot_index", first.GetLastIncludedIndex(),
				"accumulated_bytes", totalBytes+len(chunk.GetData()),
				"max_bytes", maxRecvBytes,
			)
			return status.Errorf(codes.InvalidArgument, "snapshot exceeds max size %d", maxRecvBytes)
		}
		chunks = append(chunks, chunk.GetData())
		totalBytes += len(chunk.GetData())
		if chunk.GetDone() {
			break
		}
	}

	if first == nil {
		return status.Error(codes.InvalidArgument, "empty InstallSnapshot stream")
	}

	// Assemble exact-size slice rather than using bytes.Buffer, whose power-of-2 growth
	// doubles 256+ MiB snapshots straight to a 512 MiB allocation.
	assembled := make([]byte, 0, totalBytes)
	for i, c := range chunks {
		assembled = append(assembled, c...)
		chunks[i] = nil
	}

	fullReq := &raftkvv1.InstallSnapshotRequest{
		Term:              first.GetTerm(),
		LeaderId:          first.GetLeaderId(),
		LastIncludedIndex: first.GetLastIncludedIndex(),
		LastIncludedTerm:  first.GetLastIncludedTerm(),
		Membership:        first.GetMembership(),
		Offset:            0,
		Data:              assembled,
		Done:              true,
	}
	resp, err := g.opts.Handler.HandleInstallSnapshot(stream.Context(), fullReq)
	if err != nil {
		return err
	}
	return stream.SendAndClose(resp)
}

// TimeoutNow implements raftkvv1.RaftServiceServer.
func (g *GRPCTransport) TimeoutNow(ctx context.Context, req *raftkvv1.TimeoutNowRequest) (*raftkvv1.TimeoutNowResponse, error) {
	return g.opts.Handler.HandleTimeoutNow(ctx, req)
}
