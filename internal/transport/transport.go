package transport

import (
	"context"
	"errors"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
)

const (
	// InstallSnapshotChunkSize is the 1 MiB chunk size used for client-streaming
	// InstallSnapshot RPCs (§5.4 rule 9).
	InstallSnapshotChunkSize = 1 << 20
)

var (
	// ErrPeerNotFound indicates the target peer ID is not registered in transport.
	ErrPeerNotFound = errors.New("transport: peer not found")

	// ErrTransportStopped indicates the transport has been stopped.
	ErrTransportStopped = errors.New("transport: stopped")

	// ErrPacketDropped indicates a simulated network drop or partition.
	ErrPacketDropped = errors.New("transport: packet dropped")
)

// Handler handles incoming Raft consensus RPCs on the local node.
type Handler interface {
	HandleRequestVote(ctx context.Context, req *raftkvv1.RequestVoteRequest) (*raftkvv1.RequestVoteResponse, error)
	HandlePreVote(ctx context.Context, req *raftkvv1.PreVoteRequest) (*raftkvv1.PreVoteResponse, error)
	HandleAppendEntries(ctx context.Context, req *raftkvv1.AppendEntriesRequest) (*raftkvv1.AppendEntriesResponse, error)
	HandleInstallSnapshot(ctx context.Context, req *raftkvv1.InstallSnapshotRequest) (*raftkvv1.InstallSnapshotResponse, error)
	HandleTimeoutNow(ctx context.Context, req *raftkvv1.TimeoutNowRequest) (*raftkvv1.TimeoutNowResponse, error)
}

// Transport abstracts peer-to-peer Raft RPC delivery over gRPC or SimNet.
type Transport interface {
	Start() error
	Stop() error
	AddPeer(id, addr string)
	RemovePeer(id string)
	SendRequestVote(ctx context.Context, peerID string, req *raftkvv1.RequestVoteRequest) (*raftkvv1.RequestVoteResponse, error)
	SendPreVote(ctx context.Context, peerID string, req *raftkvv1.PreVoteRequest) (*raftkvv1.PreVoteResponse, error)
	SendAppendEntries(ctx context.Context, peerID string, req *raftkvv1.AppendEntriesRequest) (*raftkvv1.AppendEntriesResponse, error)
	SendInstallSnapshot(ctx context.Context, peerID string, req *raftkvv1.InstallSnapshotRequest) (*raftkvv1.InstallSnapshotResponse, error)
	SendTimeoutNow(ctx context.Context, peerID string, req *raftkvv1.TimeoutNowRequest) (*raftkvv1.TimeoutNowResponse, error)
}
