// Package storage provides pluggable state-machine storage engines for RaftKV,
// including an ordered copy-on-write MemoryEngine and a disk-backed LSMEngine
// with WAL recovery, immutable SSTables, sparse indexes, Bloom filters, and compaction.
package storage
