// Copyright 2015 The etcd Authors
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
	goruntime "runtime"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"

	"go.etcd.io/etcd/api/v3/version"
	"go.etcd.io/etcd/pkg/v3/runtime"
)

var (
	hasLeader = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "etcd",
		Subsystem: "server",
		Name:      "has_leader",
		Help:      "Whether or not a leader exists. 1 is existence, 0 is not.",
	})
	isLeader = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "etcd",
		Subsystem: "server",
		Name:      "is_leader",
		Help:      "Whether or not this member is a leader. 1 if is, 0 otherwise.",
	})
	leaderChanges = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "etcd",
		Subsystem: "server",
		Name:      "leader_changes_seen_total",
		Help:      "The number of leader changes seen.",
	})
	learnerPromoteFailed = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "etcd",
			Subsystem: "server",
			Name:      "learner_promote_failures",
			Help:      "The total number of failed learner promotions (likely learner not ready) while this member is leader.",
		},
		[]string{"Reason"},
	)
	learnerPromoteSucceed = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "etcd",
		Subsystem: "server",
		Name:      "learner_promote_successes",
		Help:      "The total number of successful learner promotions while this member is leader.",
	})
	heartbeatSendFailures = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "etcd",
		Subsystem: "server",
		Name:      "heartbeat_send_failures_total",
		Help:      "The total number of leader heartbeat send failures (likely overloaded from slow disk).",
	})
	applySnapshotInProgress = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "etcd",
		Subsystem: "server",
		Name:      "snapshot_apply_in_progress_total",
		Help:      "1 if the server is applying the incoming snapshot. 0 if none.",
	})
	proposalsCommitted = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "etcd",
		Subsystem: "server",
		Name:      "proposals_committed_total",
		Help:      "The total number of consensus proposals committed.",
	})
	proposalsApplied = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "etcd",
		Subsystem: "server",
		Name:      "proposals_applied_total",
		Help:      "The total number of consensus proposals applied.",
	})
	proposalsPending = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "etcd",
		Subsystem: "server",
		Name:      "proposals_pending",
		Help:      "The current number of pending proposals to commit.",
	})
	proposalsFailed = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "etcd",
		Subsystem: "server",
		Name:      "proposals_failed_total",
		Help:      "The total number of failed proposals seen.",
	})
	requestDurationSec = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "etcd",
			Subsystem: "server",
			Name:      "request_duration_seconds",
			Help:      "Response latency distribution in seconds for each type.",

			// lowest bucket start of upper bound 0.001 sec (1 ms) with factor 2
			// highest bucket start of 0.001 sec * 2^13 == 8.192 sec
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 14),
		},
		[]string{"type", "success"},
	)
	leaseExpired = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "etcd_debugging",
		Subsystem: "server",
		Name:      "lease_expired_total",
		Help:      "The total number of expired leases.",
	})
	currentVersion = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "etcd",
			Subsystem: "server",
			Name:      "version",
			Help:      "Which version is running. 1 for 'server_version' label with current version.",
		},
		[]string{"server_version"},
	)
	currentGoVersion = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "etcd",
			Subsystem: "server",
			Name:      "go_version",
			Help:      "Which Go version server is running with. 1 for 'server_go_version' label with current version.",
		},
		[]string{"server_go_version"},
	)
	serverID = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "etcd",
			Subsystem: "server",
			Name:      "id",
			Help:      "Server or member ID in hexadecimal format. 1 for 'server_id' label with current ID.",
		},
		[]string{"server_id"},
	)
	serverFeatureEnabled = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "etcd_server_feature_enabled",
			Help: "Whether or not a feature is enabled. 1 is enabled, 0 is not.",
		},
		[]string{"name", "stage"},
	)
	// HeirRaft metrics (T5.2, TASKS.md). All four report 0 (their zero
	// value) when HeirRaft is disabled -- s.heirRunner is nil and
	// monitorHeirRaftMetrics is never started, so these gauges simply never
	// get Set past their initial 0, matching the "flags off => byte-identical
	// stock behaviour" accept criterion for observability too.
	heirCurrentHeir = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "etcd",
		Subsystem: "heirraft",
		Name:      "current_heir",
		Help:      "The raft ID of this leader's currently designated heir (DESIGN.md §2.3), or 0 if none.",
	})
	heirChangesTotal = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "etcd",
		Subsystem: "heirraft",
		Name:      "heir_changes_total",
		Help:      "The cumulative number of heir replacements (or losses) this raft instance has seen.",
	})
	heirNodeStabilityScore = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "etcd",
		Subsystem: "heirraft",
		Name:      "node_stability_score",
		Help:      "This node's own current stability score in [0,255], 255 = most stable (DESIGN.md §2.1).",
	})
	heirSignalHealth = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "etcd",
		Subsystem: "heirraft",
		Name:      "signal_health",
		Help:      "This node's smoothed health per stability signal in [0,1], 1 = healthy (DESIGN_UPDATE.md D7).",
	}, []string{"signal"})
	heirPeerRTTSeconds = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "etcd",
		Subsystem: "heirraft",
		Name:      "peer_rtt_seconds",
		Help:      "This node's current smoothed RTT estimate to each peer, the value the RTT-ranked heir selection reads (DESIGN_UPDATE.md E8); -1 = no estimate.",
	}, []string{"peer"})
	heirGracefulHandoverTotal = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "etcd",
		Subsystem: "heirraft",
		Name:      "graceful_handover_total",
		Help:      "The cumulative number of proactive leadership transfers this leader has triggered on score degradation (DESIGN.md §2.6).",
	})
	// O7 heirraft-isr observability (step 6a). The three isr_* gauges mirror
	// raft BasicStatus counters polled by monitorHeirRaftMetrics (like
	// heir_changes_total); the histograms are observed from the Ready loop.
	heirISRHeirSeq = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "etcd",
		Subsystem: "heirraft",
		Name:      "isr_heir_seq",
		Help:      "The current leader's heir announcement sequence (O7, HeirISR), 0 with ISR off or when not leader.",
	})
	heirISRLagDropsTotal = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "etcd",
		Subsystem: "heirraft",
		Name:      "isr_lag_drops_total",
		Help:      "The cumulative number of heirs dropped for ack lag (O7 rule R6) by this raft instance.",
	})
	heirISRBlockedIntervalsTotal = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "etcd",
		Subsystem: "heirraft",
		Name:      "isr_blocked_intervals_total",
		Help:      "The cumulative number of heartbeat intervals in which the heir blocked commit (O7) on this raft instance.",
	})
	heirCommitLatencySeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: "etcd",
		Subsystem: "heirraft",
		Name:      "commit_latency_seconds",
		Help:      "Leader-side latency from a raft entry being handed to storage to it being reported committed (observability only; all arms).",
		Buckets:   prometheus.ExponentialBuckets(0.0005, 2, 15),
	})
	heirISRCommitPauseSeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: "etcd",
		Subsystem: "heirraft",
		Name:      "isr_commit_pause_seconds",
		Help:      "Time from a leader heir announcement change, made while entries were uncommitted, to the next commit index advance (O7, HeirISR only).",
		Buckets:   prometheus.ExponentialBuckets(0.0005, 2, 15),
	})
	heirISRNoHeirWindowSeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: "etcd",
		Subsystem: "heirraft",
		Name:      "isr_no_heir_window_seconds",
		Help:      "Duration the leader had no heir between losing one and announcing the next (O7, HeirISR only).",
		Buckets:   prometheus.ExponentialBuckets(0.0005, 2, 15),
	})
	fdUsed = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "os",
		Subsystem: "fd",
		Name:      "used",
		Help:      "The number of used file descriptors.",
	})
	fdLimit = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "os",
		Subsystem: "fd",
		Name:      "limit",
		Help:      "The file descriptor limit.",
	})
)

func init() {
	prometheus.MustRegister(hasLeader)
	prometheus.MustRegister(isLeader)
	prometheus.MustRegister(leaderChanges)
	prometheus.MustRegister(heartbeatSendFailures)
	prometheus.MustRegister(applySnapshotInProgress)
	prometheus.MustRegister(proposalsCommitted)
	prometheus.MustRegister(proposalsApplied)
	prometheus.MustRegister(proposalsPending)
	prometheus.MustRegister(proposalsFailed)
	prometheus.MustRegister(requestDurationSec)
	prometheus.MustRegister(leaseExpired)
	prometheus.MustRegister(currentVersion)
	prometheus.MustRegister(currentGoVersion)
	prometheus.MustRegister(serverID)
	prometheus.MustRegister(serverFeatureEnabled)
	prometheus.MustRegister(learnerPromoteSucceed)
	prometheus.MustRegister(learnerPromoteFailed)
	prometheus.MustRegister(heirCurrentHeir)
	prometheus.MustRegister(heirSignalHealth)
	prometheus.MustRegister(heirPeerRTTSeconds)
	prometheus.MustRegister(heirChangesTotal)
	prometheus.MustRegister(heirNodeStabilityScore)
	prometheus.MustRegister(heirGracefulHandoverTotal)
	prometheus.MustRegister(heirISRHeirSeq)
	prometheus.MustRegister(heirISRLagDropsTotal)
	prometheus.MustRegister(heirISRBlockedIntervalsTotal)
	prometheus.MustRegister(heirCommitLatencySeconds)
	prometheus.MustRegister(heirISRCommitPauseSeconds)
	prometheus.MustRegister(heirISRNoHeirWindowSeconds)
	prometheus.MustRegister(fdUsed)
	prometheus.MustRegister(fdLimit)

	currentVersion.With(prometheus.Labels{
		"server_version": version.Version,
	}).Set(1)
	currentGoVersion.With(prometheus.Labels{
		"server_go_version": goruntime.Version(),
	}).Set(1)
}

func monitorFileDescriptor(lg *zap.Logger, done <-chan struct{}) {
	// This ticker will check File Descriptor Requirements ,and count all fds in used.
	// And recorded some logs when in used >= limit/5*4. Just recorded message.
	// If fds was more than 10K,It's low performance due to FDUsage() works.
	// So need to increase it.
	// See https://github.com/etcd-io/etcd/issues/11969 for more detail.
	ticker := time.NewTicker(10 * time.Minute)
	defer ticker.Stop()
	for {
		used, err := runtime.FDUsage()
		if err != nil {
			lg.Warn("failed to get file descriptor usage", zap.Error(err))
			return
		}
		fdUsed.Set(float64(used))
		limit, err := runtime.FDLimit()
		if err != nil {
			lg.Warn("failed to get file descriptor limit", zap.Error(err))
			return
		}
		fdLimit.Set(float64(limit))
		if used >= limit/5*4 {
			lg.Warn("80% of file descriptors are used", zap.Uint64("used", used), zap.Uint64("limit", limit))
		}
		select {
		case <-ticker.C:
		case <-done:
			return
		}
	}
}
