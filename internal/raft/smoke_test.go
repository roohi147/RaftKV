package raft

import (
	"testing"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestSkeletonSmoke(t *testing.T) {
	t.Parallel()
}
