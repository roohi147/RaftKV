package transport

import (
	"bytes"
	"context"
	"hash/crc32"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
)

func freeGRPCAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := lis.Addr().String()
	require.NoError(t, lis.Close())
	return addr
}

func TestGRPCResumableInstallSnapshotAcrossInterruptionAndRestart(t *testing.T) {
	stagingDir := t.TempDir()
	followerAddr := freeGRPCAddr(t)
	leaderAddr := freeGRPCAddr(t)

	payload := bytes.Repeat([]byte("resumable-snapshot-chunk-"), 10240) // 256,000 bytes (~4x 64 KiB chunks)
	totalCRC := crc32.Checksum(payload, transportCastagnoli)
	xferID := "xfer-99-3-resume-test"

	hFollower := &mockHandler{}
	trFollower, err := NewGRPC(GRPCOptions{
		ListenAddr:         followerAddr,
		Peers:              map[string]string{"n1": leaderAddr},
		Handler:            hFollower,
		SnapshotStagingDir: stagingDir,
		SnapshotChunkSize:  64 * 1024,
	})
	require.NoError(t, err)
	require.NoError(t, trFollower.Start())

	// Upload only the first 2 chunks directly via streaming RPC, then abort before Done=true
	// to simulate a mid-transfer network failure at 128 KiB.
	conn, err := grpc.NewClient(followerAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	rawClient := raftkvv1.NewRaftServiceClient(conn)

	stream, err := rawClient.InstallSnapshot(context.Background())
	require.NoError(t, err)
	for seq := range 2 {
		start := seq * 64 * 1024
		end := start + 64*1024
		part := payload[start:end]
		require.NoError(t, stream.Send(&raftkvv1.InstallSnapshotRequest{
			Term:              3,
			LeaderId:          "n1",
			LastIncludedIndex: 99,
			LastIncludedTerm:  3,
			Offset:            uint64(start), //nolint:gosec // bounded
			Data:              part,
			Done:              false,
			TransferId:        xferID,
			TotalBytes:        uint64(len(payload)),
			TotalCrc32C:       totalCRC,
			ChunkSeq:          uint64(seq),
			ChunkCrc32C:       crc32.Checksum(part, transportCastagnoli),
		}))
	}
	require.NoError(t, stream.CloseSend())
	_, err = stream.CloseAndRecv()
	require.Error(t, err)
	require.Equal(t, codes.Aborted, status.Code(err))
	require.NoError(t, conn.Close())

	// Handler must NOT have seen any partial snapshot!
	require.Equal(t, int64(0), hFollower.calls.Load())

	// Restart follower GRPCTransport on the exact same stagingDir to verify persistence across restarts.
	require.NoError(t, trFollower.Stop())

	trFollower2, err := NewGRPC(GRPCOptions{
		ListenAddr:         followerAddr,
		Peers:              map[string]string{"n1": leaderAddr},
		Handler:            hFollower,
		SnapshotStagingDir: stagingDir,
		SnapshotChunkSize:  64 * 1024,
	})
	require.NoError(t, err)
	require.NoError(t, trFollower2.Start())
	defer func() { require.NoError(t, trFollower2.Stop()) }()

	// Now create leader transport and confirm status probe sees accepted_offset == 128 KiB
	// and SendInstallSnapshot resumes from 128 KiB to completion.
	stOff, stExists, stErr := trFollower2.staging.Status(xferID, 99, 3, uint64(len(payload)), totalCRC)
	require.NoError(t, stErr)
	require.True(t, stExists)
	require.Equal(t, uint64(128*1024), stOff)

	hLeader := &mockHandler{}
	trLeader, err := NewGRPC(GRPCOptions{
		ListenAddr:              leaderAddr,
		Peers:                   map[string]string{"n2": followerAddr},
		Handler:                 hLeader,
		SnapshotProgressTimeout: 5 * time.Second,
		SnapshotInstallTimeout:  10 * time.Second,
		SnapshotChunkSize:       64 * 1024,
	})
	require.NoError(t, err)
	require.NoError(t, trLeader.Start())
	defer func() { require.NoError(t, trLeader.Stop()) }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := trLeader.SendInstallSnapshot(ctx, "n2", &raftkvv1.InstallSnapshotRequest{
		Term:              3,
		LeaderId:          "n1",
		LastIncludedIndex: 99,
		LastIncludedTerm:  3,
		TransferId:        xferID,
		Data:              payload,
		Done:              true,
	})
	require.NoError(t, err)
	require.True(t, resp.GetCompleted())
	require.Equal(t, uint64(len(payload)), resp.GetAcceptedOffset())

	// Follower handler must have received the complete, byte-identical 256,000-byte snapshot.
	require.Equal(t, int64(1), hFollower.calls.Load())
	hFollower.mu.Lock()
	gotSnap := hFollower.lastSnapshot
	hFollower.mu.Unlock()
	require.Equal(t, payload, gotSnap)

	// Staging entry must be cleaned up after completion.
	_, stExistsAfter, stErrAfter := trFollower2.staging.Status(xferID, 99, 3, uint64(len(payload)), totalCRC)
	require.NoError(t, stErrAfter)
	require.False(t, stExistsAfter)
	_ = io.EOF
}
