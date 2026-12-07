// Copyright 2026 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package etcdserver

import (
	"time"

	"go.etcd.io/raft/v3/raftpb"
)

// isrMaxPending bounds the leader-side append->commit map; exceeding it
// (entries never observed as committed) clears the map rather than growing.
const isrMaxPending = 100000

// isrReady is the slice of a raft.Ready the isrTracker needs.
type isrReady struct {
	// HasSoft is true when the Ready carries a SoftState; Lead, Leader
	// (RaftState == StateLeader), Heir and HeirSeq are then valid. Heir and
	// HeirSeq are always 0 unless the raft layer runs with HeirISR.
	HasSoft bool
	Lead    uint64
	Leader  bool
	Heir    uint64
	HeirSeq uint64
	// Commit is the commit index the loop saw (HardState.Commit when
	// present); 0 if none. The last CommittedEntries index also counts.
	Commit    uint64
	Entries   []*raftpb.Entry
	Committed []*raftpb.Entry
}

// isrOut holds what to observe for one Ready. CommitLatencies aliases an
// internal buffer valid until the next onReady call.
type isrOut struct {
	CommitLatencies []time.Duration

	PauseObserved bool
	Pause         time.Duration
	PauseHeirSeq  uint64

	WindowObserved bool
	Window         time.Duration
}

// isrTracker is the observability bookkeeping for HeirRaft ISR (O7): leader
// append->commit latency (all arms), the commit pause after an heir change
// (time from a heir announcement change, made while entries were uncommitted,
// to the next commit advance) and the no-heir window (ISR only). It is purely observational and pure
// state: the caller passes the time and acts on the returned isrOut. Not
// safe for concurrent use (the Ready loop is single-goroutine).
type isrTracker struct {
	lead    uint64
	leader  bool
	heir    uint64
	heirSeq uint64
	commit  uint64

	pending map[uint64]time.Time
	lat     []time.Duration

	pauseActive bool
	pauseStart  time.Time
	pauseBase   uint64
	pauseSeq    uint64

	windowActive bool
	windowStart  time.Time
}

func newISRTracker() *isrTracker {
	return &isrTracker{pending: make(map[uint64]time.Time)}
}

func (t *isrTracker) pendingLen() int { return len(t.pending) }

// resetLeadership drops all leader-side state (new or lost leadership).
func (t *isrTracker) resetLeadership() {
	clear(t.pending)
	t.heir, t.heirSeq = 0, 0
	t.pauseActive = false
	t.windowActive = false
}

func (t *isrTracker) onReady(r isrReady, now time.Time) isrOut {
	out := isrOut{CommitLatencies: t.lat[:0]}

	commit := t.commit
	if r.Commit > commit {
		commit = r.Commit
	}
	if n := len(r.Committed); n > 0 {
		if idx := r.Committed[n-1].GetIndex(); idx > commit {
			commit = idx
		}
	}

	seqChanged := false
	if r.HasSoft {
		// A different leader/state, or a heir sequence that went backwards
		// (new term, same node), is a new leadership: discard everything.
		if r.Lead != t.lead || r.Leader != t.leader || r.HeirSeq < t.heirSeq {
			t.resetLeadership()
		}
		t.lead, t.leader = r.Lead, r.Leader
		if t.leader && r.HeirSeq != t.heirSeq {
			// New heir announcement. Whether it starts a commit pause is
			// decided below, once this Ready's entries are accounted for.
			seqChanged = true
			switch {
			case t.heir != 0 && r.Heir == 0:
				t.windowActive, t.windowStart = true, now
			case t.heir == 0 && r.Heir != 0 && t.windowActive:
				out.WindowObserved, out.Window = true, now.Sub(t.windowStart)
				t.windowActive = false
			}
			t.heir, t.heirSeq = r.Heir, r.HeirSeq
		}
	}

	if t.leader {
		for _, e := range r.Entries {
			t.pending[e.GetIndex()] = now
		}
		if len(t.pending) > isrMaxPending {
			clear(t.pending)
		}
		for _, e := range r.Committed {
			if ts, ok := t.pending[e.GetIndex()]; ok {
				out.CommitLatencies = append(out.CommitLatencies, now.Sub(ts))
				delete(t.pending, e.GetIndex())
			}
		}
		// A pause starts only if the leader has uncommitted entries, counting
		// entries appended in this Ready and not those committed in it. With
		// nothing pending the "pause" would just be idle time until the next
		// write. A pause already running is kept (its start is not moved) when
		// a later change arrives with nothing pending.
		if seqChanged && len(t.pending) > 0 {
			t.pauseActive, t.pauseStart, t.pauseBase, t.pauseSeq = true, now, commit, r.HeirSeq
		}
		if t.pauseActive && commit > t.pauseBase {
			out.PauseObserved, out.Pause, out.PauseHeirSeq = true, now.Sub(t.pauseStart), t.pauseSeq
			t.pauseActive = false
		}
	}

	t.commit = commit
	t.lat = out.CommitLatencies
	return out
}
