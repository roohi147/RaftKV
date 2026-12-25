package server

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/roohi147/raftkv/internal/snapshot"
	"github.com/roohi147/raftkv/internal/wal"
)

// RestoreFromBackup initializes dataDir as a fresh single-node cluster from
// a downloaded backup snapshot file (§5.9).
func RestoreFromBackup(dataDir, nodeID, raftAddr, backupPath string) (retErr error) {
	if dataDir == "" || nodeID == "" || backupPath == "" {
		return fmt.Errorf("restore: data_dir, node_id, and backup file are required")
	}

	snap, err := snapshot.LoadFile(backupPath)
	if err != nil {
		return fmt.Errorf("restore: load backup snapshot %q: %w", backupPath, err)
	}

	snap.Header.Membership = []snapshot.Member{
		{
			ID:       nodeID,
			RaftAddr: raftAddr,
			Role:     snapshot.MemberVoter,
		},
	}

	walDir := filepath.Join(dataDir, "wal")
	snapDir := filepath.Join(dataDir, "snapshots")
	if mkErr := os.MkdirAll(walDir, 0o750); mkErr != nil {
		return fmt.Errorf("restore: create wal dir: %w", mkErr)
	}
	if mkErr := os.MkdirAll(snapDir, 0o750); mkErr != nil {
		return fmt.Errorf("restore: create snapshot dir: %w", mkErr)
	}

	snaps, err := snapshot.NewStore(snapDir, 2, nil)
	if err != nil {
		return fmt.Errorf("restore: open snapshot store: %w", err)
	}
	if _, saveErr := snaps.Save(snap); saveErr != nil {
		return fmt.Errorf("restore: save restored snapshot: %w", saveErr)
	}

	w, _, err := wal.Open(wal.Options{
		Dir:         walDir,
		SegmentSize: 64 * 1024 * 1024,
		SyncPolicy:  wal.SyncAlways,
		BatchWindow: 2 * time.Millisecond,
	})
	if err != nil {
		return fmt.Errorf("restore: open wal: %w", err)
	}
	defer func() {
		if closeErr := w.Close(); closeErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("restore: close wal: %w", closeErr))
		}
	}()

	term := max(1, snap.Header.Term)
	if hsErr := w.SaveHardState(wal.HardState{
		Term:        term,
		CommitIndex: snap.Header.Index,
	}); hsErr != nil {
		return fmt.Errorf("restore: save hard state: %w", hsErr)
	}
	if mkErr := w.SaveSnapshotMarker(wal.SnapshotMarker{
		Index: snap.Header.Index,
		Term:  term,
	}); mkErr != nil {
		return fmt.Errorf("restore: save snapshot marker: %w", mkErr)
	}
	return nil
}
