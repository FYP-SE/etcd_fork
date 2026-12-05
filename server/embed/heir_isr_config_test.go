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

package embed

import (
	"flag"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// O7 heirraft-isr: --experimental-heir-isr requires --experimental-heir-election.

func newValidatableConfig() *Config {
	cfg := NewConfig()
	cfg.Logger = "zap"
	cfg.LogOutputs = []string{"/dev/null"}
	return cfg
}

func TestValidateHeirISRRequiresHeirElection(t *testing.T) {
	cfg := newValidatableConfig()
	cfg.ExperimentalHeirISR = true
	err := cfg.Validate()
	require.Error(t, err)
	require.True(t, strings.Contains(err.Error(), "experimental-heir-isr") &&
		strings.Contains(err.Error(), "experimental-heir-election"), "unexpected error: %v", err)

	cfg = newValidatableConfig()
	cfg.ExperimentalHeirISR = true
	cfg.ExperimentalHeirElection = true
	require.NoError(t, cfg.Validate())
}

func TestValidateHeirISROffDefault(t *testing.T) {
	cfg := newValidatableConfig()
	require.False(t, cfg.ExperimentalHeirISR)
	require.NoError(t, cfg.Validate())

	// Existing heir flags keep their (non-)validation: lease without election
	// is still accepted.
	cfg = newValidatableConfig()
	cfg.ExperimentalHeirLease = true
	require.NoError(t, cfg.Validate())
}

func TestHeirISRFlagParsed(t *testing.T) {
	cfg := NewConfig()
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	cfg.AddFlags(fs)
	require.NoError(t, fs.Parse([]string{"--experimental-heir-isr"}))
	require.True(t, cfg.ExperimentalHeirISR)
}
