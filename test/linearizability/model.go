// Package linearizability verifies RaftKV execution histories against a
// sequential specification using Porcupine.
package linearizability

import (
	"fmt"
	"sort"

	"github.com/anishathalye/porcupine"
)

// OpKind identifies a linearizable KV state-machine operation.
type OpKind uint8

const (
	// OpPut inserts or overwrites a key-value entry.
	OpPut OpKind = iota + 1
	// OpGet reads a key's current value.
	OpGet
	// OpDelete removes a key if present.
	OpDelete
	// OpCAS atomically checks and swaps a key's value.
	OpCAS
)

// KVInput represents a single operation invocation against one key.
type KVInput struct {
	Op            OpKind
	Key           string
	Value         string
	Expected      string
	ExpectPresent bool
}

// KVOutput represents the observable return value of a KV operation.
// Uncertain is true when the RPC timed out or failed mid-flight so the server
// outcome was not observed; the operation may have taken effect at any point
// after Call, or not at all.
type KVOutput struct {
	Found     bool
	Value     string
	Deleted   bool
	Swapped   bool
	Uncertain bool
}

// KeyState is the sequential state for a single key partition.
type KeyState struct {
	Present bool
	Value   string
}

// KVModel returns the key-partitioned Porcupine sequential specification
// for Put, Get, Delete, and CompareAndSwap.
func KVModel() porcupine.Model {
	return porcupine.Model{
		Partition: partitionByKey,
		Init: func() any {
			return KeyState{}
		},
		Step: func(state any, input any, output any) (bool, any) {
			st, okSt := state.(KeyState)
			in, okIn := input.(KVInput)
			out, okOut := output.(KVOutput)
			if !okSt || !okIn || !okOut {
				return false, state
			}

			if out.Uncertain {
				switch in.Op {
				case OpPut:
					return true, KeyState{Present: true, Value: in.Value}
				case OpGet:
					return true, st
				case OpDelete:
					return true, KeyState{Present: false, Value: ""}
				case OpCAS:
					match := st.Present == in.ExpectPresent && (!in.ExpectPresent || st.Value == in.Expected)
					if match {
						return true, KeyState{Present: true, Value: in.Value}
					}
					return true, st
				default:
					return false, state
				}
			}

			switch in.Op {
			case OpPut:
				return true, KeyState{Present: true, Value: in.Value}
			case OpGet:
				if st.Present != out.Found {
					return false, state
				}
				if out.Found && st.Value != out.Value {
					return false, state
				}
				return true, st
			case OpDelete:
				if out.Deleted != st.Present {
					return false, state
				}
				return true, KeyState{Present: false, Value: ""}
			case OpCAS:
				match := st.Present == in.ExpectPresent && (!in.ExpectPresent || st.Value == in.Expected)
				if match {
					if !out.Swapped {
						return false, state
					}
					return true, KeyState{Present: true, Value: in.Value}
				}
				if out.Swapped || out.Found != st.Present {
					return false, state
				}
				if out.Found && out.Value != st.Value {
					return false, state
				}
				return true, st
			default:
				return false, state
			}
		},
		Equal: func(s1, s2 any) bool {
			return s1 == s2
		},
		DescribeOperation: func(input, output any) string {
			in, okIn := input.(KVInput)
			out, okOut := output.(KVOutput)
			if !okIn || !okOut {
				return "invalid"
			}
			suffix := ""
			if out.Uncertain {
				suffix = " [uncertain]"
			}
			switch in.Op {
			case OpPut:
				return fmt.Sprintf("Put(%q, %q)%s", in.Key, in.Value, suffix)
			case OpGet:
				return fmt.Sprintf("Get(%q) -> (%t, %q)%s", in.Key, out.Found, out.Value, suffix)
			case OpDelete:
				return fmt.Sprintf("Delete(%q) -> %t%s", in.Key, out.Deleted, suffix)
			case OpCAS:
				return fmt.Sprintf("CAS(%q, present=%t exp=%q, new=%q) -> swapped=%t (%t, %q)%s",
					in.Key, in.ExpectPresent, in.Expected, in.Value, out.Swapped, out.Found, out.Value, suffix)
			default:
				return "unknown"
			}
		},
		DescribeState: func(state any) string {
			st, ok := state.(KeyState)
			if !ok {
				return "?"
			}
			if !st.Present {
				return "<absent>"
			}
			return fmt.Sprintf("%q", st.Value)
		},
	}
}

func partitionByKey(history []porcupine.Operation) [][]porcupine.Operation {
	byKey := make(map[string][]porcupine.Operation)
	keys := make([]string, 0, 4)
	for _, op := range history {
		in, ok := op.Input.(KVInput)
		if !ok {
			continue
		}
		if _, exists := byKey[in.Key]; !exists {
			keys = append(keys, in.Key)
		}
		byKey[in.Key] = append(byKey[in.Key], op)
	}
	sort.Strings(keys)
	out := make([][]porcupine.Operation, 0, len(keys))
	for _, k := range keys {
		out = append(out, byKey[k])
	}
	return out
}
