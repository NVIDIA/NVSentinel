// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package counter

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/checks"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/config"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/statefile"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/sysfs"
)

const (
	rnrCounter = "rnr_nak_retry_err"
	rnrPath    = "hw_counters/rnr_nak_retry_err"
	rnrKey     = "mlx5_0:1:rnr_nak_retry_err"
)

// loadedCounterCfg returns a config loaded through config.LoadConfig, so
// each counter carries the severity and description the monitor ships
// with rather than values chosen by the test.
func loadedCounterCfg(t *testing.T, names ...string) *config.Config {
	t.Helper()

	toml := "[counterDetection]\nenabled = true\n"
	for _, name := range names {
		toml += "\n[[counterDetection.counters]]\nname = \"" + name + "\"\n" +
			"enabled = true\nthresholdType = \"delta\"\nthreshold = 0\n"
	}

	path := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(path, []byte(toml), 0o600))

	cfg, err := config.LoadConfig(path)
	require.NoError(t, err)

	return cfg
}

func degradationCheckName(layer string) string {
	if layer == testIBLayer {
		return checks.InfiniBandDegradationCheckName
	}

	return checks.EthernetDegradationCheckName
}

// rnrCheck builds the degradation check of the given link layer over one
// compute device whose RNR NAK counter the test drives. The check reads
// the persisted state when it is built, so a test seeds mgr first.
func rnrCheck(
	t *testing.T, layer string, mgr *statefile.Manager, bootIDChanged bool, counters ...string,
) (*counterStubDevice, checks.Check) {
	t.Helper()

	device := &counterStubDevice{numaNode: 0, linkLayer: layer, counters: map[string]uint64{rnrPath: 10}}
	reader := newCounterStubNode().add("mlx5_0", device).reader()
	classifier := counterClassifier(t, reader, map[string][]string{"mlx5_0": {"PIX"}})
	cfg := loadedCounterCfg(t, counters...)
	strategy := pb.ProcessingStrategy_EXECUTE_REMEDIATION

	if layer == testIBLayer {
		return device, NewInfiniBandDegradationCheck(testNode, reader, cfg, classifier, strategy, mgr, bootIDChanged)
	}

	return device, NewEthernetDegradationCheck(testNode, reader, cfg, classifier, strategy, mgr, bootIDChanged)
}

// fatalRNRLatch persists the state a monitor version that classified the
// counter as fatal leaves behind: a latched fatal breach and the snapshot
// taken when it latched.
func fatalRNRLatch(mgr *statefile.Manager, checkName string, snapshot uint64) {
	mgr.UpdateCounterSnapshots(map[string]statefile.CounterSnapshot{
		rnrKey: {Value: snapshot, Timestamp: time.Now().Add(-time.Hour)},
	})
	mgr.UpdateBreachFlags(map[string]statefile.CounterBreachFlag{
		rnrKey: {Breached: true, CheckName: checkName, IsFatal: true, Device: "mlx5_0", Port: "1"},
	})
}

func forEachLinkLayer(t *testing.T, test func(t *testing.T, layer string)) {
	t.Helper()

	for _, layer := range []string{testIBLayer, "Ethernet"} {
		t.Run(layer, func(t *testing.T) { test(t, layer) })
	}
}

func TestCounterCheck_RNRNAKIncrementIsNotFatal(t *testing.T) {
	// rnr_nak_retry_err counts RNR NAKs the requester received, including
	// ones for requests that then succeed, and the cause is on the
	// receiver. An increment must be reported, but never as a fatal event
	// that recommends replacing the requester node.
	forEachLinkLayer(t, func(t *testing.T, layer string) {
		checkName := degradationCheckName(layer)
		device, check := rnrCheck(t, layer, counterStateManager(t), false, rnrCounter)

		events, err := check.Run()
		require.NoError(t, err)
		require.Empty(t, events, "the first poll only seeds the snapshot")

		device.counters[rnrPath]++

		events, err = check.Run()
		require.NoError(t, err)
		require.Len(t, events, 1)

		evt := events[0]
		assert.False(t, evt.IsFatal)
		assert.False(t, evt.IsHealthy)
		assert.Equal(t, pb.RecommendedAction_NONE, evt.RecommendedAction)
		assert.Equal(t, checkName, evt.CheckName)
		assert.Equal(t, []string{rnrCounter}, evt.ErrorCode)
		assert.NotContains(t, evt.Message, "severed")
		assert.NotContains(t, evt.Message, "exhausted")
	})
}

func TestCounterCheck_ReleasesFatalLatchOfCounterNoLongerFatal(t *testing.T) {
	// A latch persisted while the counter was classified fatal would hold
	// its fatal condition until the next counter reset or reboot. The
	// first poll releases it. The snapshot moves to the current reading,
	// so increments that accumulated behind the latch are not reported
	// again under the new severity.
	forEachLinkLayer(t, func(t *testing.T, layer string) {
		mgr := counterStateManager(t)
		checkName := degradationCheckName(layer)
		fatalRNRLatch(mgr, checkName, 3)
		device, check := rnrCheck(t, layer, mgr, false, rnrCounter)

		events, err := check.Run()
		require.NoError(t, err)
		require.Len(t, events, 1, "the stale fatal latch must produce exactly one recovery")

		evt := events[0]
		assert.True(t, evt.IsHealthy)
		assert.False(t, evt.IsFatal)
		assert.Equal(t, pb.RecommendedAction_NONE, evt.RecommendedAction)
		assert.Equal(t, checkName, evt.CheckName)
		assert.Equal(t, []string{rnrCounter}, evt.ErrorCode,
			"the recovery must carry the counter code so it clears only its own condition")
		require.Len(t, evt.EntitiesImpacted, 2)
		assert.Equal(t, "mlx5_0", evt.EntitiesImpacted[0].EntityValue)
		assert.Equal(t, "1", evt.EntitiesImpacted[1].EntityValue)

		assert.NotContains(t, mgr.BreachFlags(), rnrKey)
		assert.Equal(t, uint64(10), mgr.CounterSnapshots()[rnrKey].Value,
			"the snapshot must move to the current reading")

		events, err = check.Run()
		require.NoError(t, err)
		assert.Empty(t, events, "increments from before the release must not be reported again")

		device.counters[rnrPath]++

		events, err = check.Run()
		require.NoError(t, err)
		require.Len(t, events, 1, "a new increment is reported under the current severity")
		assert.False(t, events[0].IsFatal)
		assert.False(t, events[0].IsHealthy)
	})
}

func TestCounterCheck_SweepClearsFatalLatchOfUnreadableCounterNoLongerFatal(t *testing.T) {
	// Evaluation releases the latch only when it reads the counter. While
	// the counter is unreadable the sweep clears the latch, so the fatal
	// condition does not wait for the counter to come back.
	forEachLinkLayer(t, func(t *testing.T, layer string) {
		mgr := counterStateManager(t)
		checkName := degradationCheckName(layer)
		fatalRNRLatch(mgr, checkName, 3)
		device, check := rnrCheck(t, layer, mgr, false, rnrCounter)
		device.counterUnreadable = true

		events, err := check.Run()
		require.NoError(t, err)
		require.Len(t, events, 1)

		evt := events[0]
		assert.True(t, evt.IsHealthy)
		assert.False(t, evt.IsFatal)
		assert.Equal(t, checkName, evt.CheckName)
		assert.Equal(t, []string{rnrCounter}, evt.ErrorCode)
		assert.Contains(t, evt.Message, "no longer fatal")
		assert.NotContains(t, mgr.BreachFlags(), rnrKey)

		device.counterUnreadable = false

		events, err = check.Run()
		require.NoError(t, err)
		assert.Empty(t, events, "increments from behind the latch must not be reported")

		device.counters[rnrPath]++

		events, err = check.Run()
		require.NoError(t, err)
		require.Len(t, events, 1)
		assert.False(t, events[0].IsFatal)
		assert.False(t, events[0].IsHealthy)
	})
}

func TestSweepStaleBreaches_DropsSnapshotOnlyOfCounterNoLongerFatal(t *testing.T) {
	// The sweep drops a snapshot only where the next read must seed a new
	// one. A disabled counter or an ineligible device keeps its snapshot.
	const key = "mlx5_0:1:link_downed"

	for name, tc := range map[string]struct {
		counterSeverity   map[string]bool
		ineligibleDevices map[string]bool
		snapshotKept      bool
	}{
		"counter disabled":        {map[string]bool{}, nil, true},
		"device ineligible":       {map[string]bool{"link_downed": true}, map[string]bool{"mlx5_0": true}, true},
		"counter no longer fatal": {map[string]bool{"link_downed": false}, nil, false},
	} {
		t.Run(name, func(t *testing.T) {
			ev := NewEvaluator(testNode, &sysfs.MockReader{}, pb.ProcessingStrategy_EXECUTE_REMEDIATION,
				map[string]statefile.CounterSnapshot{key: {Value: 3}},
				map[string]statefile.CounterBreachFlag{
					key: {Breached: true, CheckName: checks.InfiniBandDegradationCheckName, IsFatal: true},
				}, false)

			events := ev.SweepStaleBreaches(tc.counterSeverity, tc.ineligibleDevices, checks.InfiniBandDegradationCheckName)
			require.Len(t, events, 1)

			_, kept := ev.Snapshots()[key]
			assert.Equal(t, tc.snapshotKept, kept)
		})
	}
}

func TestCounterCheck_BaselineDoesNotReassertFatalLatchOfCounterNoLongerFatal(t *testing.T) {
	// A latch recorded as fatal before the baseline reconciliation ran is
	// re-asserted after the check-scoped clear. For a counter that is no
	// longer fatal that would publish a fatal event right after a reboot.
	// The reconciliation consumes the latch instead, both when the counter
	// is readable and when it is not.
	for _, unreadable := range []bool{false, true} {
		name := "readable"
		if unreadable {
			name = "unreadable"
		}

		t.Run(name, func(t *testing.T) {
			forEachLinkLayer(t, func(t *testing.T, layer string) {
				mgr := counterStateManager(t)
				fatalRNRLatch(mgr, degradationCheckName(layer), 3)
				device, check := rnrCheck(t, layer, mgr, true, rnrCounter)
				device.counterUnreadable = unreadable

				events, err := check.Run()
				require.NoError(t, err)
				require.NotEmpty(t, events)
				assert.Empty(t, events[0].EntitiesImpacted, "the clear leads the batch")

				for _, e := range events {
					assert.False(t, e.IsFatal, "no fatal event may follow the clear: %s", e.Message)
					assert.True(t, e.IsHealthy, "only the clear and healthy baselines are expected: %s", e.Message)
				}

				assert.NotContains(t, mgr.BreachFlags(), rnrKey, "the latch must be consumed")

				device.counterUnreadable = false

				events, err = check.Run()
				require.NoError(t, err)
				assert.Empty(t, events, "increments from before the reconciliation must not be reported")
			})
		})
	}
}
