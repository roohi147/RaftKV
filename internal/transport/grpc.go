package transport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
)

const maxStreamSnapshotBytes = 512 * 1024 * 1024 // 512 MiB

// GRPCOptions configures a gRPC-backed Raft Transport.
type GRPCOptions struct {
	ListenAddr      string
	Peers           map[string]string
	Handler         Handler
	ServerCreds     credentials.TransportCredentials
	DialCreds       credentials.TransportCredentials
	MaxRecvMsgBytes int
	MaxSendMsgBytes int
}

// GRPCTransport implements Transport over gRPC with client-streaming InstallSnapshot.
type GRPCTransport struct {
	raftkvv1.UnimplementedRaftServiceServer

	opts GRPCOptions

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
	peersCopy := make(map[string]string, len(opts.Peers))
	for k, v := range opts.Peers {
		peersCopy[k] = v
	}
	return &GRPCTransport{
		opts:    opts,
		peers:   peersCopy,
		conns:   make(map[string]*grpc.ClientConn),
		clients: make(map[string]raftkvv1.RaftServiceClient),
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

// SendInstallSnapshot streams req.Data to peerID in InstallSnapshotChunkSize (1 MiB) chunks.
func (g *GRPCTransport) SendInstallSnapshot(ctx context.Context, peerID string, req *raftkvv1.InstallSnapshotRequest) (*raftkvv1.InstallSnapshotResponse, error) {
	cl, err := g.getClient(peerID)
	if err != nil {
		return nil, err
	}
	stream, err := cl.InstallSnapshot(ctx)
	if err != nil {
		return nil, err
	}

	data := req.GetData()
	total := len(data)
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
			return nil, serr
		}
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
			return nil, serr
		}
	}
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
		first *raftkvv1.InstallSnapshotRequest
		buf   bytes.Buffer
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
		if buf.Len() < 0 || chunk.GetOffset() != uint64(buf.Len()) { //nolint:gosec // bytes.Buffer.Len is always >= 0
			return status.Errorf(codes.InvalidArgument, "unexpected snapshot chunk offset %d (expected %d)", chunk.GetOffset(), buf.Len())
		}
		if buf.Len()+len(chunk.GetData()) > maxStreamSnapshotBytes {
			return status.Errorf(codes.InvalidArgument, "snapshot exceeds max size %d", maxStreamSnapshotBytes)
		}
		buf.Write(chunk.GetData())
		if chunk.GetDone() {
			break
		}
	}

	if first == nil {
		return status.Error(codes.InvalidArgument, "empty InstallSnapshot stream")
	}

	fullReq := &raftkvv1.InstallSnapshotRequest{
		Term:              first.GetTerm(),
		LeaderId:          first.GetLeaderId(),
		LastIncludedIndex: first.GetLastIncludedIndex(),
		LastIncludedTerm:  first.GetLastIncludedTerm(),
		Membership:        first.GetMembership(),
		Offset:            0,
		Data:              buf.Bytes(),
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
