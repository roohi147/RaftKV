// Command raftkv provides the CLI client for interacting with a RaftKV cluster.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"

	raftkvv1 "github.com/roohi147/raftkv/gen/raftkv/v1"
	"github.com/roohi147/raftkv/internal/security"
	"github.com/roohi147/raftkv/pkg/client"
)

var version = "dev"

type cliOpts struct {
	addrs        []string
	adminAddr    string
	tlsCA        string
	tlsCert      string
	tlsKey       string
	token        string
	tokenFile    string
	insecureDev  bool
	jsonOutput   bool
	timeout      time.Duration
	expectAbsent bool
}

func main() {
	if err := newRootCmd(os.Stdout, os.Stderr).Execute(); err != nil {
		os.Exit(1)
	}
}

func newRootCmd(stdout, stderr io.Writer) *cobra.Command {
	opts := &cliOpts{}
	root := &cobra.Command{
		Use:           "raftkv",
		Short:         "RaftKV distributed key-value store CLI",
		Version:       version,
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.SetOut(stdout)
	root.SetErr(stderr)

	pf := root.PersistentFlags()
	pf.StringSliceVar(&opts.addrs, "addrs", []string{"127.0.0.1:8001"}, "cluster client gRPC addresses")
	pf.StringVar(&opts.adminAddr, "admin-addr", "127.0.0.1:9001", "target node HTTP admin/metrics address (host:port)")
	pf.StringVar(&opts.tlsCA, "tls-ca", "", "path to TLS CA certificate")
	pf.StringVar(&opts.tlsCert, "tls-cert", "", "path to client TLS certificate")
	pf.StringVar(&opts.tlsKey, "tls-key", "", "path to client TLS private key")
	pf.StringVar(&opts.token, "token", "", "bearer authentication token")
	pf.StringVar(&opts.tokenFile, "token-file", "", "path to file containing bearer token")
	pf.BoolVar(&opts.insecureDev, "insecure-dev", false, "connect without TLS (dev only)")
	pf.BoolVar(&opts.jsonOutput, "json", false, "emit JSON output")
	pf.DurationVar(&opts.timeout, "timeout", 5*time.Second, "per-operation timeout")

	root.AddCommand(
		newPutCmd(opts, stdout),
		newGetCmd(opts, stdout),
		newDeleteCmd(opts, stdout),
		newCASCmd(opts, stdout),
		newScanCmd(opts, stdout),
		newScanPrefixCmd(opts, stdout),
		newTxnCmd(opts, stdout),
		newStatusCmd(opts, stdout),
		newMembersCmd(opts, stdout),
		newAddNodeCmd(opts, stdout),
		newRemoveNodeCmd(opts, stdout),
		newTransferLeaderCmd(opts, stdout),
		newBackupCmd(opts, stdout),
		newVerifyBackupCmd(opts, stdout),
		newStorageStatsCmd(opts, stdout),
		newSnapshotStatusCmd(opts, stdout),
		newHealthCmd(opts, stdout),
		newReplicationStatusCmd(opts, stdout),
		newDiagnosticsCmd(opts, stdout),
	)
	return root
}

func (o *cliOpts) openClient() (*client.Client, error) {
	cOpts := client.Options{
		Addrs:      o.addrs,
		RPCTimeout: o.timeout,
	}
	if !o.insecureDev {
		if o.tlsCA == "" {
			return nil, errors.New("TLS CA certificate required via --tls-ca (or pass --insecure-dev)")
		}
		dialCreds, err := security.NewClientCredentials(o.tlsCA, o.tlsCert, o.tlsKey, "")
		if err != nil {
			return nil, err
		}
		cOpts.DialCreds = dialCreds
	}

	tok := o.token
	if tok == "" && o.tokenFile != "" {
		tokens, err := security.LoadTokens(o.tokenFile)
		if err != nil {
			return nil, err
		}
		tok = tokens[0]
	}
	if tok == "" {
		tok = os.Getenv("RAFTKV_TOKEN")
	}
	if tok != "" {
		cOpts.PerRPCCreds = security.NewBearerTokenCredentials(tok, !o.insecureDev)
	}

	return client.New(cOpts)
}

func (o *cliOpts) withClient(fn func(context.Context, *client.Client) error) error {
	c, err := o.openClient()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), o.timeout)
	defer cancel()
	runErr := fn(ctx, c)
	return errors.Join(runErr, c.Close())
}

func newPutCmd(opts *cliOpts, out io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "put <key> <value>",
		Short: "Store a key-value pair",
		Args:  cobra.ExactArgs(2),
		RunE: func(_ *cobra.Command, args []string) error {
			return opts.withClient(func(ctx context.Context, c *client.Client) error {
				dedup, err := c.Put(ctx, args[0], []byte(args[1]))
				if err != nil {
					return err
				}
				return writeResult(out, opts.jsonOutput, map[string]any{
					"ok":           true,
					"key":          args[0],
					"deduplicated": dedup,
				}, "OK\n")
			})
		},
	}
}

func newGetCmd(opts *cliOpts, out io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "get <key>",
		Short: "Read a key linearly via the leader",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			return opts.withClient(func(ctx context.Context, c *client.Client) error {
				val, found, err := c.Get(ctx, args[0])
				if err != nil {
					return err
				}
				if !found {
					return writeResult(out, opts.jsonOutput, map[string]any{
						"key":   args[0],
						"found": false,
					}, "(not found)\n")
				}
				return writeResult(out, opts.jsonOutput, map[string]any{
					"key":   args[0],
					"found": true,
					"value": string(val),
				}, "%s\n", string(val))
			})
		},
	}
}

func newDeleteCmd(opts *cliOpts, out io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "delete <key>",
		Short: "Delete a key",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			return opts.withClient(func(ctx context.Context, c *client.Client) error {
				deleted, err := c.Delete(ctx, args[0])
				if err != nil {
					return err
				}
				text := "NOT_FOUND\n"
				if deleted {
					text = "DELETED\n"
				}
				return writeResult(out, opts.jsonOutput, map[string]any{
					"key":     args[0],
					"deleted": deleted,
				}, "%s", text)
			})
		},
	}
}

func newCASCmd(opts *cliOpts, out io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "cas <key> <expected> <new>",
		Short: "Atomically compare-and-swap a key's value",
		Args:  cobra.ExactArgs(3),
		RunE: func(_ *cobra.Command, args []string) error {
			return opts.withClient(func(ctx context.Context, c *client.Client) error {
				expectedPresent := !opts.expectAbsent
				var expectedBytes []byte
				if expectedPresent {
					expectedBytes = []byte(args[1])
				}
				res, err := c.CompareAndSwap(ctx, args[0], expectedBytes, expectedPresent, []byte(args[2]))
				if err != nil {
					return err
				}
				if err := writeResult(out, opts.jsonOutput, map[string]any{
					"key":           args[0],
					"swapped":       res.Swapped,
					"key_exists":    res.KeyExists,
					"current_value": string(res.CurrentValue),
					"deduplicated":  res.Deduplicated,
				}, "SWAPPED=%t EXISTS=%t CURRENT=%q\n", res.Swapped, res.KeyExists, string(res.CurrentValue)); err != nil {
					return err
				}
				if !res.Swapped {
					return errors.New("compare-and-swap mismatch")
				}
				return nil
			})
		},
	}
	cmd.Flags().BoolVar(&opts.expectAbsent, "expect-absent", false, "require key to be absent before swap")
	return cmd
}

func newScanCmd(opts *cliOpts, out io.Writer) *cobra.Command {
	var (
		limit      uint32
		maxBytes   uint32
		cursor     string
		reverse    bool
		consistent bool
	)
	cmd := &cobra.Command{
		Use:   "scan [start-key] [end-key]",
		Short: "Scan ordered keys in [start-key, end-key)",
		Args:  cobra.MaximumNArgs(2),
		RunE: func(_ *cobra.Command, args []string) error {
			var start, end string
			if len(args) >= 1 {
				start = args[0]
			}
			if len(args) >= 2 {
				end = args[1]
			}
			return opts.withClient(func(ctx context.Context, c *client.Client) error {
				res, err := c.Scan(ctx, client.ScanOptions{
					StartKey:           start,
					EndKey:             end,
					Limit:              limit,
					MaxBytes:           maxBytes,
					Cursor:             cursor,
					Reverse:            reverse,
					ConsistentSnapshot: consistent,
				})
				if err != nil {
					return err
				}
				return printScanResult(out, opts.jsonOutput, res)
			})
		},
	}
	cmd.Flags().Uint32Var(&limit, "limit", 0, "maximum keys per page")
	cmd.Flags().Uint32Var(&maxBytes, "max-bytes", 0, "maximum response payload bytes")
	cmd.Flags().StringVar(&cursor, "cursor", "", "pagination token from previous page")
	cmd.Flags().BoolVar(&reverse, "reverse", false, "scan in descending key order")
	cmd.Flags().BoolVar(&consistent, "consistent", false, "pin point-in-time snapshot across pages")
	return cmd
}

func newScanPrefixCmd(opts *cliOpts, out io.Writer) *cobra.Command {
	var (
		limit      uint32
		maxBytes   uint32
		cursor     string
		reverse    bool
		consistent bool
	)
	cmd := &cobra.Command{
		Use:   "scan-prefix <prefix>",
		Short: "Scan ordered keys sharing a prefix",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			return opts.withClient(func(ctx context.Context, c *client.Client) error {
				res, err := c.ScanPrefix(ctx, args[0], client.ScanOptions{
					Limit:              limit,
					MaxBytes:           maxBytes,
					Cursor:             cursor,
					Reverse:            reverse,
					ConsistentSnapshot: consistent,
				})
				if err != nil {
					return err
				}
				return printScanResult(out, opts.jsonOutput, res)
			})
		},
	}
	cmd.Flags().Uint32Var(&limit, "limit", 0, "maximum keys per page")
	cmd.Flags().Uint32Var(&maxBytes, "max-bytes", 0, "maximum response payload bytes")
	cmd.Flags().StringVar(&cursor, "cursor", "", "pagination token from previous page")
	cmd.Flags().BoolVar(&reverse, "reverse", false, "scan in descending key order")
	cmd.Flags().BoolVar(&consistent, "consistent", false, "pin point-in-time snapshot across pages")
	return cmd
}

func printScanResult(out io.Writer, asJSON bool, res client.ScanResult) error {
	if asJSON {
		jsonItems := make([]map[string]any, len(res.Items))
		for i, kv := range res.Items {
			jsonItems[i] = map[string]any{
				"key":   kv.Key,
				"value": string(kv.Value),
			}
		}
		return writeJSON(out, map[string]any{
			"items":       jsonItems,
			"next_cursor": res.NextCursor,
			"has_more":    res.HasMore,
			"read_index":  res.ReadIndex,
		})
	}
	var sb strings.Builder
	for _, kv := range res.Items {
		fmt.Fprintf(&sb, "%s=%s\n", kv.Key, string(kv.Value))
	}
	if res.HasMore {
		fmt.Fprintf(&sb, "NEXT_CURSOR=%s\n", res.NextCursor)
	}
	_, err := fmt.Fprint(out, sb.String())
	return err
}

func newTxnCmd(opts *cliOpts, out io.Writer) *cobra.Command {
	var (
		ifValues []string
		ifExists []string
		ifAbsent []string
		puts     []string
		deletes  []string
	)
	cmd := &cobra.Command{
		Use:   "txn",
		Short: "Execute an atomic multi-key compare-and-mutate transaction",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			return opts.withClient(func(ctx context.Context, c *client.Client) error {
				txn := c.BeginTxn()
				for _, kvStr := range ifValues {
					k, v, ok := strings.Cut(kvStr, "=")
					if !ok || k == "" {
						return fmt.Errorf("invalid --if expression %q (expected key=value)", kvStr)
					}
					txn.IfValue(k, []byte(v))
				}
				for _, k := range ifExists {
					txn.IfExists(k)
				}
				for _, k := range ifAbsent {
					txn.IfAbsent(k)
				}
				for _, kvStr := range puts {
					k, v, ok := strings.Cut(kvStr, "=")
					if !ok || k == "" {
						return fmt.Errorf("invalid --put expression %q (expected key=value)", kvStr)
					}
					txn.Put(k, []byte(v))
				}
				for _, k := range deletes {
					txn.Delete(k)
				}

				res, err := txn.Commit(ctx)
				if err != nil {
					return err
				}
				if err := writeResult(out, opts.jsonOutput, map[string]any{
					"succeeded":    res.Succeeded,
					"applied_ops":  res.AppliedOps,
					"deduplicated": res.Deduplicated,
					"failed_key":   res.FailedKey,
				}, "SUCCEEDED=%t APPLIED_OPS=%d FAILED_KEY=%q\n", res.Succeeded, res.AppliedOps, res.FailedKey); err != nil {
					return err
				}
				if !res.Succeeded {
					return fmt.Errorf("transaction condition failed on key %q", res.FailedKey)
				}
				return nil
			})
		},
	}
	cmd.Flags().StringArrayVar(&ifValues, "if", nil, "require key=value before committing (repeatable)")
	cmd.Flags().StringArrayVar(&ifExists, "if-exists", nil, "require key exists before committing (repeatable)")
	cmd.Flags().StringArrayVar(&ifAbsent, "if-absent", nil, "require key does not exist before committing (repeatable)")
	cmd.Flags().StringArrayVar(&puts, "put", nil, "put key=value inside transaction (repeatable)")
	cmd.Flags().StringArrayVar(&deletes, "delete", nil, "delete key inside transaction (repeatable)")
	return cmd
}

func newStatusCmd(opts *cliOpts, out io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Query cluster node status",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			return opts.withClient(func(ctx context.Context, c *client.Client) error {
				st, err := c.Status(ctx, "")
				if err != nil {
					return err
				}
				return writeResult(out, opts.jsonOutput, map[string]any{
					"node_id":            st.GetNodeId(),
					"role":               st.GetRole(),
					"term":               st.GetTerm(),
					"leader_id":          st.GetLeaderId(),
					"leader_client_addr": st.GetLeaderClientAddr(),
					"commit_index":       st.GetCommitIndex(),
					"applied_index":      st.GetAppliedIndex(),
					"last_log_index":     st.GetLastLogIndex(),
					"last_log_term":      st.GetLastLogTerm(),
				}, "node=%s role=%s term=%d leader=%s commit=%d applied=%d last_log=%d@%d\n",
					st.GetNodeId(), st.GetRole(), st.GetTerm(), st.GetLeaderId(),
					st.GetCommitIndex(), st.GetAppliedIndex(), st.GetLastLogIndex(), st.GetLastLogTerm())
			})
		},
	}
}

func newMembersCmd(opts *cliOpts, out io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "members",
		Short: "List Raft cluster members",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			return opts.withClient(func(ctx context.Context, c *client.Client) error {
				st, err := c.Status(ctx, "")
				if err != nil {
					return err
				}
				if opts.jsonOutput {
					return writeJSON(out, st.GetMembers())
				}
				var sb strings.Builder
				for _, m := range st.GetMembers() {
					role := "voter"
					if m.GetRole() == raftkvv1.MemberRole_MEMBER_ROLE_LEARNER {
						role = "learner"
					}
					fmt.Fprintf(&sb, "%s\t%s\t%s\n", m.GetId(), m.GetRaftAddr(), role)
				}
				_, err = fmt.Fprint(out, sb.String())
				return err
			})
		},
	}
}

func newAddNodeCmd(opts *cliOpts, out io.Writer) *cobra.Command {
	var asLearner bool
	cmd := &cobra.Command{
		Use:   "add-node <node-id> <raft-addr>",
		Short: "Add a peer to the Raft cluster",
		Args:  cobra.ExactArgs(2),
		RunE: func(_ *cobra.Command, args []string) error {
			return opts.withClient(func(ctx context.Context, c *client.Client) error {
				members, err := c.AddNode(ctx, args[0], args[1], asLearner)
				if err != nil {
					return err
				}
				return writeResult(out, opts.jsonOutput, map[string]any{
					"added":   args[0],
					"members": members,
				}, "ADDED %s (members=%d)\n", args[0], len(members))
			})
		},
	}
	cmd.Flags().BoolVar(&asLearner, "learner", false, "keep node as non-voting learner")
	return cmd
}

func newRemoveNodeCmd(opts *cliOpts, out io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "remove-node <node-id>",
		Short: "Remove a peer from the Raft cluster",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			return opts.withClient(func(ctx context.Context, c *client.Client) error {
				members, err := c.RemoveNode(ctx, args[0])
				if err != nil {
					return err
				}
				return writeResult(out, opts.jsonOutput, map[string]any{
					"removed": args[0],
					"members": members,
				}, "REMOVED %s (members=%d)\n", args[0], len(members))
			})
		},
	}
}

func newTransferLeaderCmd(opts *cliOpts, out io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "transfer-leader [target-node-id]",
		Short: "Transfer Raft leadership gracefully",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			var target string
			if len(args) == 1 {
				target = args[0]
			}
			return opts.withClient(func(ctx context.Context, c *client.Client) error {
				newLeader, err := c.TransferLeadership(ctx, target)
				if err != nil {
					return err
				}
				return writeResult(out, opts.jsonOutput, map[string]any{
					"new_leader_id": newLeader,
				}, "NEW_LEADER=%s\n", newLeader)
			})
		},
	}
}

func newBackupCmd(opts *cliOpts, out io.Writer) *cobra.Command {
	var outFile string
	cmd := &cobra.Command{
		Use:   "backup",
		Short: "Download a consistent cluster snapshot backup",
		Args:  cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) (retErr error) {
			if outFile == "" {
				return errors.New("output file required via -o/--output")
			}
			tmpPath := filepath.Clean(outFile + ".tmp")
			f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600) //nolint:gosec // user-specified backup output path
			if err != nil {
				return err
			}
			cleanupTmp := true
			defer func() {
				if cleanupTmp {
					retErr = errors.Join(retErr, f.Close(), os.Remove(tmpPath))
				}
			}()

			var index, term uint64
			runErr := opts.withClient(func(ctx context.Context, c *client.Client) error {
				var bErr error
				index, term, bErr = c.Backup(ctx, f)
				return bErr
			})
			if runErr != nil {
				return runErr
			}
			if syncErr := f.Sync(); syncErr != nil {
				return syncErr
			}
			if closeErr := f.Close(); closeErr != nil {
				return closeErr
			}
			if renErr := os.Rename(tmpPath, filepath.Clean(outFile)); renErr != nil {
				return renErr
			}
			cleanupTmp = false

			return writeResult(out, opts.jsonOutput, map[string]any{
				"file":  outFile,
				"index": index,
				"term":  term,
			}, "BACKUP_SAVED=%s index=%d term=%d\n", outFile, index, term)
		},
	}
	cmd.Flags().StringVarP(&outFile, "output", "o", "", "output snapshot file path")
	return cmd
}

func writeResult(out io.Writer, asJSON bool, payload any, format string, args ...any) error {
	if asJSON {
		return writeJSON(out, payload)
	}
	_, err := fmt.Fprintf(out, format, args...)
	return err
}

func writeJSON(out io.Writer, v any) error {
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}
