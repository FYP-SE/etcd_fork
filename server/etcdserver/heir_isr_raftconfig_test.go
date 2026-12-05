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

	"go.uber.org/zap/zaptest"

	"go.etcd.io/etcd/server/v3/config"
	"go.etcd.io/raft/v3"
)

// O7 heirraft-isr: --experimental-heir-isr and isr-drop-ticks reach raft.Config.

func TestRaftConfig_HeirISRWired(t *testing.T) {
	cfg := config.ServerConfig{
		Logger:                   zaptest.NewLogger(t),
		ElectionTicks:            10,
		ExperimentalHeirElection: true,
		ExperimentalHeirISR:      true,
		ExperimentalHeirConfig:   "isr-drop-ticks=4",
	}
	rc, _ := raftConfig(cfg, 1, raft.NewMemoryStorage())
	if !rc.HeirISR || !rc.HeirElection {
		t.Fatalf("HeirISR=%v HeirElection=%v, want both true", rc.HeirISR, rc.HeirElection)
	}
	if rc.HeirISRDropTicks != 4 {
		t.Fatalf("HeirISRDropTicks = %d, want 4", rc.HeirISRDropTicks)
	}
}

func TestRaftConfig_HeirISRDefaultDropTicksUnset(t *testing.T) {
	cfg := config.ServerConfig{
		Logger:                   zaptest.NewLogger(t),
		ElectionTicks:            10,
		ExperimentalHeirElection: true,
		ExperimentalHeirISR:      true,
	}
	rc, _ := raftConfig(cfg, 1, raft.NewMemoryStorage())
	if rc.HeirISRDropTicks != 0 { // raft.Config.validate fills its own default (2)
		t.Fatalf("HeirISRDropTicks = %d, want 0 (raft default)", rc.HeirISRDropTicks)
	}
}

// Stock and the heirraft-final config (election + lease + graceful handover,
// log-priority off) leave HeirISR off.
func TestRaftConfig_StockAndHeirRaftFinalLeaveISROff(t *testing.T) {
	stock := config.ServerConfig{Logger: zaptest.NewLogger(t), ElectionTicks: 10}
	rc, _ := raftConfig(stock, 1, raft.NewMemoryStorage())
	if rc.HeirISR || rc.HeirISRDropTicks != 0 {
		t.Fatalf("stock: HeirISR=%v drop=%d", rc.HeirISR, rc.HeirISRDropTicks)
	}
	final := config.ServerConfig{
		Logger:                       zaptest.NewLogger(t),
		ElectionTicks:                10,
		ExperimentalHeirElection:     true,
		ExperimentalHeirLease:        true,
		ExperimentalGracefulHandover: true,
	}
	rc, runner := raftConfig(final, 1, raft.NewMemoryStorage())
	if runner == nil || !rc.HeirElection {
		t.Fatal("heirraft-final: election not wired")
	}
	if rc.HeirISR || rc.HeirISRDropTicks != 0 {
		t.Fatalf("heirraft-final: HeirISR=%v drop=%d, want off", rc.HeirISR, rc.HeirISRDropTicks)
	}
}
