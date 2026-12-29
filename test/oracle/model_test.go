// Package oracle_test checks settlement histories against a sequential reference
// model. A history holds only what an outsider can see: offsetkeeper's public
// Hooks events, broker state (the source log, the DLQ topic, OffsetFetch, what a
// restart redelivers), what the test's own handler saw, and the commit requests
// and DLQ acks on the consumer's wire. The model never takes a hook's word for a
// settlement: a record counts only once its handler returned nil or its dead
// letter's ack arrived. Everything is in _test files: no importable API.
package oracle_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// Event is one step of a history. Ops, by who reports them:
//   - broker: "log" (the records a partition holds), "dlq" (a dead letter is in
//     the DLQ topic), "broker" (committed offset; -1 = none);
//   - the test's handler: "start", "returned" (Err = what it returned);
//   - the consumer's wire: "send" (a commit request leaves), "reply" (its
//     successful response arrives), "ack" (a successful DLQ produce response
//     arrives), "assigned" (an OffsetFetch response names the partitions a
//     join added);
//   - offsetkeeper's hooks: "settled", "retry", "commit";
//   - the test: "restart", "drained".
//
// Offset is a record's offset, except for "send", "reply", "commit" and "broker",
// where it is a committed offset (next to read).
type Event struct {
	Op      string    `json:"op"`
	Member  string    `json:"m,omitempty"` // which consumer
	P       int32     `json:"p"`
	Offset  int64     `json:"o"`
	Offsets []int64   `json:"offsets,omitempty"` // log: the offsets the partition holds, gaps and all
	Keys    []*string `json:"keys,omitempty"`    // log: their keys; null is a nil key, a lane of its own
	Dead    bool      `json:"dead,omitempty"`    // settled by a DLQ ack
	Err     string    `json:"err,omitempty"`     // returned, commit: the error
}

// Trace is a history as stored under testdata.
type Trace struct {
	Name     string  `json:"name"`
	Ordering string  `json:"ordering"`       // ByPartition or ByKey
	Want     string  `json:"want,omitempty"` // "" = the model accepts; else the violation it must report
	Note     string  `json:"note,omitempty"` // why a failed scenario's history was kept
	Wire     bool    `json:"wire,omitempty"` // the consumers' wire was recorded; any "reply" implies it
	Events   []Event `json:"events"`
}

type partition struct {
	log       []int64
	keys      map[int64]*string
	done      map[int64]bool // handler returned nil or DLQ ack arrived; true = by the ack
	inDLQ     map[int64]bool
	members   map[string]*member
	committed int64 // last broker observation
	acked     int64 // highest commit that returned nil
	floor     int64 // committed at the last restart: nothing below it may come back
}

// member is what one consumer did with one partition since it was last assigned
// it: one uninterrupted ownership.
type member struct {
	last   map[string]int64 // lane -> offset of the latest start
	active map[int64]bool   // an attempt has started and not returned
	failed map[int64]bool   // the latest return was an error
	done   map[int64]bool   // as partition.done, by this member
	sent   map[int64]int64  // committed offset requested -> the checkpoint known at its latest send
	reply  map[int64]bool   // committed offset -> a successful reply since its last "commit"
}

func (s *partition) member(name string) *member {
	if s.members[name] == nil {
		s.members[name] = &member{
			last: map[string]int64{}, active: map[int64]bool{}, failed: map[int64]bool{},
			done: map[int64]bool{}, sent: map[int64]int64{}, reply: map[int64]bool{},
		}
	}
	return s.members[name]
}

// check replays tr and returns the first violation, or nil.
func check(tr Trace) error {
	if tr.Ordering != "ByPartition" && tr.Ordering != "ByKey" {
		return fmt.Errorf("unknown ordering %q", tr.Ordering)
	}
	wired := tr.Wire || slices.ContainsFunc(tr.Events, func(e Event) bool { return e.Op == "reply" })
	parts := map[int32]*partition{}
	part := func(p int32) *partition {
		if parts[p] == nil {
			parts[p] = &partition{
				keys: map[int64]*string{}, done: map[int64]bool{}, inDLQ: map[int64]bool{},
				members: map[string]*member{}, committed: -1, acked: -1,
			}
		}
		return parts[p]
	}
	for i, e := range tr.Events {
		var err error
		s := part(e.P)
		switch e.Op {
		case "log":
			for j, o := range e.Offsets {
				if n := len(s.log); n > 0 && o <= s.log[n-1] {
					err = fmt.Errorf("log offset %d does not follow %d", o, s.log[n-1])
					break
				}
				s.log = append(s.log, o)
				if j < len(e.Keys) {
					s.keys[o] = e.Keys[j]
				}
			}
		case "assigned":
			delete(s.members, e.Member)
		case "start":
			err = s.start(s.member(e.Member), e.Offset, tr.Ordering == "ByKey")
		case "returned":
			m := s.member(e.Member)
			open := m.active[e.Offset]
			delete(m.active, e.Offset)
			switch {
			case !open:
				err = fmt.Errorf("offset %d returned without starting", e.Offset)
			case e.Err != "":
				m.failed[e.Offset] = true
			default:
				m.failed[e.Offset] = false
				m.done[e.Offset], s.done[e.Offset] = false, false
			}
		case "ack":
			m := s.member(e.Member)
			if !m.failed[e.Offset] {
				err = fmt.Errorf("offset %d was dead-lettered though its handler did not fail", e.Offset)
				break
			}
			m.done[e.Offset], s.done[e.Offset] = true, true
		case "retry":
			if !s.member(e.Member).failed[e.Offset] {
				err = fmt.Errorf("offset %d retried without a failed attempt", e.Offset)
			}
		case "settled":
			byAck, ok := s.member(e.Member).done[e.Offset]
			switch {
			case e.Dead && (!ok || !byAck):
				err = fmt.Errorf("offset %d settled as dead-lettered before its DLQ ack arrived", e.Offset)
			case !e.Dead && (!ok || byAck):
				err = fmt.Errorf("offset %d settled though its handler had not returned nil", e.Offset)
			}
		case "send":
			if err = s.prefix(e.Offset); err == nil {
				err = s.owned(e.Member, e.Offset)
			}
			s.member(e.Member).sent[e.Offset] = s.checkpoint()
		case "reply", "commit": // the success, seen on the wire and then by the hook
			if e.Op == "commit" {
				if err = s.prefix(e.Offset); err != nil || e.Err != "" {
					delete(s.member(e.Member).reply, e.Offset) // that commit is over
					break                                      // a failed commit may or may not be applied: the broker samples say
				}
			}
			m := s.member(e.Member)
			known, sent := m.sent[e.Offset]
			switch {
			case !sent:
				err = fmt.Errorf("commit %d reported done with no request on the wire", e.Offset)
			case e.Offset < known:
				// A rewind even if a later commit hides it from the broker samples.
				err = fmt.Errorf("commit %d succeeded though %d was already committed when it was sent", e.Offset, known)
			case e.Op == "reply":
				m.reply[e.Offset] = true
			case wired && !m.reply[e.Offset]:
				// A hook's word alone must not move the checkpoint.
				err = fmt.Errorf("commit %d reported successful with no successful reply on the wire", e.Offset)
			}
			if e.Op == "commit" {
				delete(m.reply, e.Offset) // a later commit needs its own
			}
			if err != nil {
				break
			}
			s.acked = max(s.acked, e.Offset)
		case "dlq":
			if !slices.Contains(s.log, e.Offset) {
				err = fmt.Errorf("DLQ holds offset %d, which the source log does not", e.Offset)
			}
			s.inDLQ[e.Offset] = true
		case "broker":
			// The committed offset only moves forward: a lost or failed commit
			// excuses not advancing, never going back.
			if high := s.checkpoint(); e.Offset < high {
				err = fmt.Errorf("broker rewound to %d below %d", e.Offset, high)
				break
			}
			if e.Offset >= 0 {
				if err = s.prefix(e.Offset); err != nil {
					break
				}
				for o, byAck := range s.done {
					if byAck && o < e.Offset && !s.inDLQ[o] {
						err = fmt.Errorf("committed %d, but offset %d was dead-lettered and the DLQ does not hold it", e.Offset, o)
					}
				}
			}
			s.committed = e.Offset
		case "restart": // every consumer is gone: uncommitted work does not count
			for _, s := range parts {
				for o := range s.done {
					if o >= s.committed {
						delete(s.done, o)
					}
				}
				clear(s.members)
				s.floor = max(s.committed, 0)
			}
		case "drained":
			for p, s := range parts {
				if n := len(s.log); n > 0 && s.committed != s.log[n-1]+1 {
					err = fmt.Errorf("not drained: partition %d committed %d, log ends at %d", p, s.committed, s.log[n-1])
				}
			}
		default:
			err = fmt.Errorf("unknown op %q", e.Op)
		}
		if err != nil {
			return fmt.Errorf("event %d (%s p%d %d): %w", i, e.Op, e.P, e.Offset, err)
		}
	}
	return nil
}

// lane names the records that must run one at a time: the partition, or one key.
func (s *partition) lane(o int64, byKey bool) string {
	switch k := s.keys[o]; {
	case !byKey:
		return "partition"
	case k == nil:
		return "nil key"
	default:
		return "key " + *k
	}
}

// checkpoint is the highest committed offset the history has shown so far.
func (s *partition) checkpoint() int64 { return max(s.committed, s.acked) }

// owned checks that a commit of o rests on its sender: above the checkpoint,
// only what this member settled since it was assigned the partition counts, not
// an earlier owner's uncommitted work.
func (s *partition) owned(name string, o int64) error {
	done := s.member(name).done
	for _, x := range s.log {
		if x >= o {
			break
		}
		if _, ok := done[x]; !ok && x >= s.checkpoint() {
			return fmt.Errorf("commit %d is past offset %d, which %s has not settled", o, x, name)
		}
	}
	return nil
}

// start checks that member m may begin offset o now: it was fetched, it was not
// committed before the last restart, no attempt at it is open, m has not moved
// past it, and every earlier record of its lane is committed or was settled by m
// itself. So a second attempt follows only a failed one.
func (s *partition) start(m *member, o int64, byKey bool) error {
	if !slices.Contains(s.log, o) {
		return fmt.Errorf("offset %d was never fetched", o)
	}
	if o < s.floor {
		return fmt.Errorf("offset %d was redelivered though %d was committed before the restart", o, s.floor)
	}
	if m.active[o] {
		return fmt.Errorf("offset %d started again before its attempt returned", o)
	}
	lane := s.lane(o, byKey)
	if last, ok := m.last[lane]; ok {
		if _, done := m.done[o]; o < last || o == last && done {
			return fmt.Errorf("order: offset %d handled again after offset %d of the same lane", o, last)
		}
	}
	for _, x := range s.log {
		if x >= o {
			break
		}
		if _, done := m.done[x]; !done && x >= s.checkpoint() && s.lane(x, byKey) == lane {
			return fmt.Errorf("order: offset %d handled before offset %d of the same lane settled", o, x)
		}
	}
	m.last[lane], m.active[o] = o, true
	return nil
}

// prefix checks that committing o skips no unsettled fetched record.
func (s *partition) prefix(o int64) error {
	if !slices.Contains(s.log, o-1) {
		return fmt.Errorf("commit %d is not one past a fetched record", o)
	}
	for _, x := range s.log {
		if x >= o {
			break
		}
		if _, ok := s.done[x]; !ok {
			return fmt.Errorf("commit %d is past unsettled offset %d", o, x)
		}
	}
	return nil
}

// TestFixtures replays every stored history offline: no broker needed. A file
// without "want" is a recorded or hand-written good history; bad_*.json files
// name the violation the model must report.
func TestFixtures(t *testing.T) {
	files, err := filepath.Glob("testdata/*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("no fixtures: %v", err)
	}
	for _, f := range files {
		t.Run(strings.TrimSuffix(filepath.Base(f), ".json"), func(t *testing.T) {
			data, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			var tr Trace
			if err := json.Unmarshal(data, &tr); err != nil {
				t.Fatal(err)
			}
			if bad := strings.HasPrefix(filepath.Base(f), "bad_"); bad != (tr.Want != "") {
				t.Fatalf("a fixture has want exactly when it is named bad_*; want = %q", tr.Want)
			}
			switch err := check(tr); {
			case tr.Want == "" && err != nil:
				t.Errorf("check() = %v, want nil", err)
			case tr.Want != "" && (err == nil || !strings.Contains(err.Error(), tr.Want)):
				t.Errorf("check() = %v, want a violation containing %q", err, tr.Want)
			}
		})
	}
}
