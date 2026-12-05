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

package config

import "testing"

// O7 heirraft-isr: the isr-drop-ticks tunable (raft.Config.HeirISRDropTicks).

func TestParseHeirTunables_ISRDropTicks(t *testing.T) {
	for _, v := range []string{"1", "2", "20"} {
		got, err := ParseHeirTunables("isr-drop-ticks=" + v)
		if err != nil {
			t.Fatalf("isr-drop-ticks=%s: %v", v, err)
		}
		want := HeirTunables{}
		switch v {
		case "1":
			want.ISRDropTicks = 1
		case "2":
			want.ISRDropTicks = 2
		case "20":
			want.ISRDropTicks = 20
		}
		if got != want {
			t.Fatalf("isr-drop-ticks=%s: got %+v, want %+v", v, got, want)
		}
	}
}

func TestParseHeirTunables_ISRDropTicksCombinesWithOtherKeys(t *testing.T) {
	got, err := ParseHeirTunables("heir-sync-grace=10,isr-drop-ticks=5")
	if err != nil {
		t.Fatal(err)
	}
	if got.HeirSyncGrace != 10 || got.ISRDropTicks != 5 {
		t.Fatalf("got %+v", got)
	}
}

func TestParseHeirTunables_ISRDropTicksRejected(t *testing.T) {
	for _, s := range []string{
		"isr-drop-ticks=0",
		"isr-drop-ticks=21",
		"isr-drop-ticks=-1",
		"isr-drop-ticks=abc",
		"isr-drop-ticks=1.5",
		"isr-drop-ticks=2,isr-drop-ticks=3", // duplicate
	} {
		if _, err := ParseHeirTunables(s); err == nil {
			t.Errorf("ParseHeirTunables(%q): want error, got nil", s)
		}
	}
}
