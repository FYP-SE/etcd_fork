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
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
)

// O7 heirraft-isr step 6a: observability bookkeeping driven by the Ready
// loop. isrTracker is pure (callers pass the time) so it is unit-testable.
// It derives leadership and heir changes by comparing each Ready's SoftState
// with the last one it saw, so with HeirISR off (SoftState.Heir/HeirSeq
// always 0) the pause/window parts never fire.

var t0 = time.Unix(1000, 0)

func at(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }

func ents(idx ...uint64) []*raftpb.Entry {
	out := make([]*raftpb.Entry, len(idx))
	for i, v := range idx {
		out[i] = &raftpb.Entry{Index: new(v)}
	}
	return out
}

// soft is a Ready with a SoftState: leader (Lead 1) or follower (Lead 2).
func soft(leader bool, heir, seq, commit uint64) isrReady {
	lead := uint64(2)
	if leader {
		lead = 1
	}
	return isrReady{HasSoft: true, Lead: lead, Leader: leader, Heir: heir, HeirSeq: seq, Commit: commit}
}

// ---- commit latency ----

func TestIsrTracker_CommitLatency(t *testing.T) {
	tr := newISRTracker()
	tr.onReady(soft(true, 0, 0, 0), at(0))
	tr.onReady(isrReady{Entries: ents(5, 6)}, at(0))
	if tr.pendingLen() != 2 {
		t.Fatalf("pending = %d, want 2", tr.pendingLen())
	}
	out := tr.onReady(isrReady{Committed: ents(5, 6, 7)}, at(40))
	if len(out.CommitLatencies) != 2 || out.CommitLatencies[0] != 40*time.Millisecond {
		t.Fatalf("latencies = %v, want two of 40ms", out.CommitLatencies)
	}
	if tr.pendingLen() != 0 {
		t.Fatalf("pending = %d after commit, want 0", tr.pendingLen())
	}
	out = tr.onReady(isrReady{Committed: ents(5)}, at(50))
	if len(out.CommitLatencies) != 0 {
		t.Fatalf("double observation: %v", out.CommitLatencies)
	}
}

// A single-node leader may append and commit in the same Ready.
func TestIsrTracker_CommitLatencySameReady(t *testing.T) {
	tr := newISRTracker()
	tr.onReady(soft(true, 0, 0, 0), at(0))
	out := tr.onReady(isrReady{Entries: ents(3), Committed: ents(3)}, at(7))
	if len(out.CommitLatencies) != 1 || out.CommitLatencies[0] != 0 {
		t.Fatalf("latencies = %v, want one of 0", out.CommitLatencies)
	}
}

func TestIsrTracker_CommitLatencyOnlyWhileLeader(t *testing.T) {
	tr := newISRTracker()
	tr.onReady(soft(false, 0, 0, 0), at(0))
	tr.onReady(isrReady{Entries: ents(1, 2, 3)}, at(0))
	if tr.pendingLen() != 0 {
		t.Fatalf("follower recorded %d entries", tr.pendingLen())
	}
	out := tr.onReady(isrReady{Committed: ents(1)}, at(10))
	if len(out.CommitLatencies) != 0 {
		t.Fatalf("follower observed %v", out.CommitLatencies)
	}
}

func TestIsrTracker_CommitLatencyClearedOnLeadershipChange(t *testing.T) {
	tr := newISRTracker()
	tr.onReady(soft(true, 0, 0, 0), at(0))
	tr.onReady(isrReady{Entries: ents(5)}, at(0))
	// Leadership lost: map cleared, nothing observed.
	r := soft(false, 0, 0, 0)
	r.Committed = ents(5)
	out := tr.onReady(r, at(10))
	if len(out.CommitLatencies) != 0 || tr.pendingLen() != 0 {
		t.Fatalf("after loss: observed %v pending %d", out.CommitLatencies, tr.pendingLen())
	}
	// Re-elected: entries recorded while the old leadership was current are
	// gone, entries of the new leadership are kept.
	tr.onReady(soft(true, 0, 0, 0), at(20))
	tr.onReady(isrReady{Entries: ents(5)}, at(20))
	r = soft(false, 0, 0, 0)
	tr.onReady(r, at(25))
	r = soft(true, 0, 0, 0)
	r.Entries = ents(9)
	tr.onReady(r, at(30))
	if tr.pendingLen() != 1 {
		t.Fatalf("pending = %d, want 1 (only the post-change entry)", tr.pendingLen())
	}
}

func TestIsrTracker_CommitLatencyMapBound(t *testing.T) {
	tr := newISRTracker()
	tr.onReady(soft(true, 0, 0, 0), at(0))
	for i := uint64(1); i <= isrMaxPending; i++ {
		tr.onReady(isrReady{Entries: ents(i)}, at(0))
	}
	if tr.pendingLen() != isrMaxPending {
		t.Fatalf("pending = %d, want %d", tr.pendingLen(), isrMaxPending)
	}
	// One more exceeds the bound: map cleared (the entry that tipped it over
	// is not kept either), so memory stays bounded.
	tr.onReady(isrReady{Entries: ents(isrMaxPending + 1)}, at(0))
	if tr.pendingLen() != 0 {
		t.Fatalf("pending = %d after overflow, want 0", tr.pendingLen())
	}
	tr.onReady(isrReady{Entries: ents(1)}, at(0))
	if tr.pendingLen() != 1 {
		t.Fatalf("tracker unusable after overflow: pending = %d", tr.pendingLen())
	}
}

// ---- commit pause ----

// softEnts is a leader/follower Ready with a SoftState that also appends the
// given entries (so they count as uncommitted when a heir change is seen).
func softEnts(leader bool, heir, seq, commit uint64, idx ...uint64) isrReady {
	r := soft(leader, heir, seq, commit)
	r.Entries = ents(idx...)
	return r
}

func TestIsrTracker_PauseObservedOncePerChange(t *testing.T) {
	tr := newISRTracker()
	tr.onReady(soft(true, 0, 0, 10), at(0))
	tr.onReady(isrReady{Entries: ents(11)}, at(50))
	out := tr.onReady(soft(true, 2, 1, 10), at(100))
	if out.PauseObserved {
		t.Fatal("pause observed with no commit advance")
	}
	if out = tr.onReady(isrReady{Commit: 10}, at(150)); out.PauseObserved {
		t.Fatal("pause observed with commit unchanged")
	}
	out = tr.onReady(isrReady{Commit: 11}, at(180))
	if !out.PauseObserved || out.Pause != 80*time.Millisecond || out.PauseHeirSeq != 1 {
		t.Fatalf("got %+v, want pause 80ms seq 1", out)
	}
	if out = tr.onReady(isrReady{Commit: 12}, at(200)); out.PauseObserved {
		t.Fatal("pause observed twice for one change")
	}
}

// The commit index is also read off the last committed entry when no
// HardState commit is supplied.
func TestIsrTracker_PauseCommitFromCommittedEntries(t *testing.T) {
	tr := newISRTracker()
	tr.onReady(soft(true, 0, 0, 10), at(0))
	tr.onReady(softEnts(true, 2, 1, 10, 11), at(100))
	out := tr.onReady(isrReady{Committed: ents(11)}, at(130))
	if !out.PauseObserved || out.Pause != 30*time.Millisecond {
		t.Fatalf("got %+v, want pause 30ms", out)
	}
}

// A heir change while nothing is uncommitted (e.g. bring-up before any write)
// starts no pause: a later commit must not report the idle time as a pause.
func TestIsrTracker_PauseNotStartedWithNothingPending(t *testing.T) {
	tr := newISRTracker()
	tr.onReady(soft(true, 0, 0, 10), at(0))
	if out := tr.onReady(soft(true, 2, 1, 10), at(100)); out.PauseObserved {
		t.Fatalf("pause observed at the change: %+v", out)
	}
	// First write arrives much later and commits.
	tr.onReady(isrReady{Entries: ents(11)}, at(5900))
	out := tr.onReady(isrReady{Committed: ents(11), Commit: 11}, at(5940))
	if out.PauseObserved {
		t.Fatalf("idle time observed as a pause: %+v", out)
	}
	if len(out.CommitLatencies) != 1 {
		t.Fatalf("commit latency should still be observed: %+v", out)
	}
}

// Entries appended in the same Ready as the change count as uncommitted.
func TestIsrTracker_PauseStartsWithEntriesInSameReady(t *testing.T) {
	tr := newISRTracker()
	tr.onReady(soft(true, 0, 0, 10), at(0))
	tr.onReady(softEnts(true, 2, 1, 10, 11), at(100))
	out := tr.onReady(isrReady{Commit: 11}, at(150))
	if !out.PauseObserved || out.Pause != 50*time.Millisecond || out.PauseHeirSeq != 1 {
		t.Fatalf("got %+v, want pause 50ms seq 1", out)
	}
}

// Entries committed in the same Ready as the change are no longer pending, so
// they do not start a pause.
func TestIsrTracker_PauseNotStartedWhenSameReadyCommitsEverything(t *testing.T) {
	tr := newISRTracker()
	tr.onReady(soft(true, 0, 0, 10), at(0))
	tr.onReady(isrReady{Entries: ents(11)}, at(50))
	r := soft(true, 2, 1, 10)
	r.Committed = ents(11)
	tr.onReady(r, at(100))
	if out := tr.onReady(isrReady{Commit: 12}, at(200)); out.PauseObserved {
		t.Fatalf("pause observed although nothing was pending: %+v", out)
	}
}

// A later change with nothing pending does not drop or move an earlier pause
// that is still running.
func TestIsrTracker_PauseKeptWhenLaterChangeHasNothingPending(t *testing.T) {
	tr := newISRTracker()
	tr.onReady(soft(true, 0, 0, 10), at(0))
	tr.onReady(softEnts(true, 2, 1, 10, 11), at(0))
	// White-box: force an empty pending map at the second change (in practice
	// only reachable after the isrMaxPending overflow clear).
	clear(tr.pending)
	tr.onReady(soft(true, 3, 2, 10), at(60))
	out := tr.onReady(isrReady{Commit: 11}, at(100))
	if !out.PauseObserved || out.Pause != 100*time.Millisecond || out.PauseHeirSeq != 1 {
		t.Fatalf("got %+v, want 100ms from the first change, seq 1", out)
	}
}

func TestIsrTracker_PauseOverwriteOnDoubleChange(t *testing.T) {
	tr := newISRTracker()
	tr.onReady(soft(true, 0, 0, 10), at(0))
	tr.onReady(softEnts(true, 2, 1, 10, 11), at(0))
	tr.onReady(soft(true, 3, 2, 10), at(60))
	out := tr.onReady(isrReady{Commit: 11}, at(100))
	if !out.PauseObserved || out.Pause != 40*time.Millisecond || out.PauseHeirSeq != 2 {
		t.Fatalf("got %+v, want 40ms (from the second change) seq 2", out)
	}
}

func TestIsrTracker_PauseInertWithISROffAndOnFollower(t *testing.T) {
	tr := newISRTracker()
	// ISR off: SoftState Heir/HeirSeq stay 0 however the heir changes.
	tr.onReady(softEnts(true, 0, 0, 10, 11), at(0))
	tr.onReady(soft(true, 0, 0, 10), at(10))
	if out := tr.onReady(isrReady{Commit: 11}, at(20)); out.PauseObserved || out.WindowObserved {
		t.Fatalf("observed with ISR off: %+v", out)
	}
	// A follower never tracks a pause.
	tr.onReady(softEnts(false, 2, 1, 11, 12), at(30))
	if out := tr.onReady(isrReady{Commit: 12}, at(40)); out.PauseObserved {
		t.Fatal("pause observed on a follower")
	}
}

func TestIsrTracker_PauseResetOnLeadershipLoss(t *testing.T) {
	tr := newISRTracker()
	tr.onReady(soft(true, 0, 0, 10), at(0))
	tr.onReady(softEnts(true, 2, 1, 10, 11), at(0))
	tr.onReady(soft(false, 0, 0, 10), at(10))
	tr.onReady(soft(true, 0, 0, 20), at(20))
	if out := tr.onReady(isrReady{Commit: 21}, at(30)); out.PauseObserved {
		t.Fatal("stale pause observed after re-election")
	}
}

// ---- no-heir window ----

func TestIsrTracker_NoHeirWindow(t *testing.T) {
	tr := newISRTracker()
	tr.onReady(soft(true, 0, 0, 0), at(0))
	if out := tr.onReady(soft(true, 2, 1, 0), at(0)); out.WindowObserved {
		t.Fatal("window observed on first heir set")
	}
	if out := tr.onReady(soft(true, 0, 2, 0), at(100)); out.WindowObserved {
		t.Fatal("window observed at its start")
	}
	out := tr.onReady(soft(true, 3, 3, 0), at(350))
	if !out.WindowObserved || out.Window != 250*time.Millisecond {
		t.Fatalf("got %+v, want window 250ms", out)
	}
	// A direct heir-to-heir change is not a window.
	if out = tr.onReady(soft(true, 2, 4, 0), at(400)); out.WindowObserved {
		t.Fatal("window observed on heir->heir change")
	}
	// The window ends once: no re-observation.
	if out = tr.onReady(isrReady{Commit: 1}, at(500)); out.WindowObserved {
		t.Fatal("window observed twice")
	}
}

func TestIsrTracker_NoHeirWindowResetOnLeadershipLoss(t *testing.T) {
	tr := newISRTracker()
	tr.onReady(soft(true, 0, 0, 0), at(0))
	tr.onReady(soft(true, 2, 1, 0), at(0))
	tr.onReady(soft(true, 0, 2, 0), at(100))
	tr.onReady(soft(false, 0, 0, 0), at(200))
	tr.onReady(soft(true, 0, 0, 0), at(300))
	out := tr.onReady(soft(true, 2, 1, 0), at(400))
	if out.WindowObserved {
		t.Fatalf("partial window observed: %+v", out)
	}
}

// A new term whose leader had the same Lead/State as before still resets:
// the heir sequence restarts, so a lower HeirSeq marks a new leadership.
func TestIsrTracker_HeirSeqRegressionIsNewLeadership(t *testing.T) {
	tr := newISRTracker()
	tr.onReady(soft(true, 0, 0, 0), at(0))
	tr.onReady(soft(true, 2, 1, 0), at(0))
	tr.onReady(soft(true, 0, 2, 0), at(100))
	out := tr.onReady(soft(true, 3, 1, 0), at(300))
	if out.WindowObserved {
		t.Fatalf("window observed across a seq regression: %+v", out)
	}
}
