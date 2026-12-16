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

package state

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/checks"
	"github.com/nvidia/nvsentinel/health-monitors/nic-health-monitor/pkg/statefile"
)

// threeSingletonCards has three single-port cards of the same role, so a
// down port on one of them is below the decisive peer mode.
func threeSingletonCards(layer string) *stubNode {
	node := newStubNode()
	for i, pci := range []string{"0000:03:00.0", "0000:04:00.0", "0000:05:00.0"} {
		node.addIB(fmt.Sprintf("mlx5_%d", i), &stubDevice{
			pciAddress: pci, numaNode: 0, ports: map[int]stubPort{1: upPort(layer)},
		})
	}

	return node
}

// entitySet returns the entities of an event as "type=value" strings.
func entitySet(e *pb.HealthEvent) map[string]bool {
	set := make(map[string]bool, len(e.EntitiesImpacted))
	for _, ent := range e.EntitiesImpacted {
		set[ent.EntityType+"="+ent.EntityValue] = true
	}

	return set
}

func isPortEvent(e *pb.HealthEvent) bool {
	for _, ent := range e.EntitiesImpacted {
		if ent.EntityType == checks.EntityTypePort {
			return true
		}
	}

	return false
}

// eventsNamingOnly returns the events whose entities are exactly {NIC: value}.
func eventsNamingOnly(events []*pb.HealthEvent, value string) []*pb.HealthEvent {
	var out []*pb.HealthEvent

	for _, e := range events {
		if len(e.EntitiesImpacted) == 1 &&
			e.EntitiesImpacted[0].EntityType == checks.EntityTypeNIC &&
			e.EntitiesImpacted[0].EntityValue == value {
			out = append(out, e)
		}
	}

	return out
}

func TestState_CardFault_EntityIsNeverNamedByAPortEvent(t *testing.T) {
	cases := []struct {
		name          string
		pciUnreadable bool
		wantCard      string
	}{
		{name: "resolved PCI address", wantCard: "0000:03:00"},
		{name: "unreadable PCI address", pciUnreadable: true, wantCard: "pci-unknown/mlx5_0"},
	}

	for _, layer := range bothLayers {
		for _, tc := range cases {
			t.Run(layer+"/"+tc.name, func(t *testing.T) {
				node := threeSingletonCards(layer)
				node.ib["mlx5_0"].pciUnreadable = tc.pciUnreadable
				check, _ := newLayerCheckOn(t, layer, node, 0, freshStateManager(t), suppressedStart, false)
				require.Empty(t, runPoll(t, check))

				node.ib["mlx5_0"].ports[1] = downPort(layer)
				events := runPoll(t, check)

				node.ib["mlx5_0"].ports[1] = upPort(layer)
				events = append(events, runPoll(t, check)...)

				cardEvts := eventsNamingOnly(events, tc.wantCard)
				require.Len(t, cardEvts, 2, "the card must FATAL and recover under the same entity")
				assert.True(t, cardEvts[0].IsFatal)
				assert.True(t, cardEvts[1].IsHealthy)

				var portEvts int

				for _, e := range events {
					if !isPortEvent(e) {
						continue
					}

					portEvts++
					portEntities := entitySet(e)

					for _, card := range cardEvts {
						named := true
						for entity := range entitySet(card) {
							named = named && portEntities[entity]
						}

						assert.False(t, named, "port event %v names every entity of card event %v",
							e.EntitiesImpacted, card.EntitiesImpacted)
					}
				}

				assert.Equal(t, 2, portEvts, "precondition: the port FATAL and its recovery")
			})
		}
	}
}

func TestState_LegacyFallbackLatch_ClearsAfterUpgrade(t *testing.T) {
	// The previous release keyed the card of a device with an unreadable
	// PCI address by the device name, and its fault named {NIC: mlx5_0}.
	// After the upgrade the device has a new card key, so the old latch is
	// never judged again. It must clear, with its old entity, once the
	// device's current card is healthy, and not while that card is still
	// anomalous.
	cases := []struct {
		name          string
		pciUnreadable bool
		newCard       string
	}{
		{name: "PCI address still unreadable", pciUnreadable: true, newCard: "pci-unknown/mlx5_0"},
		{name: "PCI address readable after restart", newCard: "0000:03:00"},
	}

	for _, layer := range bothLayers {
		for _, tc := range cases {
			t.Run(layer+"/"+tc.name, func(t *testing.T) {
				mgr := freshStateManager(t)
				mgr.UpdateAnomalousCards(map[string]statefile.AnomalousCardFlag{
					"mlx5_0": {LinkLayer: layer},
				}, layer)

				node := threeSingletonCards(layer)
				node.ib["mlx5_0"].pciUnreadable = tc.pciUnreadable
				node.ib["mlx5_0"].ports[1] = downPort(layer)
				check, _ := newLayerCheckOn(t, layer, node, 0, mgr, suppressedStart, false)

				events := runPoll(t, check)
				require.Len(t, eventsNamingOnly(events, tc.newCard), 1, "the anomaly is reported under the new key")
				assert.Empty(t, eventsNamingOnly(events, "mlx5_0"),
					"the old fault must stay while the card is still anomalous")
				assert.Equal(t, map[string]bool{"mlx5_0": true, tc.newCard: true}, cardAnomalyLatch(t, check))

				node.ib["mlx5_0"].ports[1] = upPort(layer)
				events = runPoll(t, check)

				legacy := eventsNamingOnly(events, "mlx5_0")
				require.Len(t, legacy, 1, "the old fault must clear with its own entity")
				assert.True(t, legacy[0].IsHealthy)
				require.Len(t, eventsNamingOnly(events, tc.newCard), 1)
				assert.True(t, eventsNamingOnly(events, tc.newCard)[0].IsHealthy)
				assert.Empty(t, cardAnomalyLatch(t, check))
				assert.Empty(t, mgr.AnomalousCardsFor(layer), "the cleared latch must leave the state file")

				assert.Empty(t, runPoll(t, check))
			})
		}
	}
}

func TestState_DeviceNamedLikeAnotherCard_DoesNotReleaseThatCardsLatch(t *testing.T) {
	// Device "0000:03:00" sits on card 0000:04:00, while mlx5_1 sits on
	// card 0000:03:00. The latch of card 0000:03:00 must not be taken for
	// a legacy device-name latch of "0000:03:00" and released because
	// that device's own card is healthy.
	for _, layer := range bothLayers {
		t.Run(layer, func(t *testing.T) {
			node := newStubNode()
			for name, pci := range map[string]string{
				"0000:03:00": "0000:04:00.0",
				"mlx5_1":     "0000:03:00.0",
				"mlx5_2":     "0000:05:00.0",
			} {
				node.addIB(name, &stubDevice{
					pciAddress: pci, numaNode: 0, ports: map[int]stubPort{1: upPort(layer)},
				})
			}

			check, _ := newLayerCheckOn(t, layer, node, 0, freshStateManager(t), suppressedStart, false)
			require.Empty(t, runPoll(t, check))

			node.ib["mlx5_1"].ports[1] = downPort(layer)
			events := runPoll(t, check)
			events = append(events, runPoll(t, check)...)

			cardEvts := eventsNamingOnly(events, "0000:03:00")
			require.Len(t, cardEvts, 1, "the card FATALs once")
			assert.True(t, cardEvts[0].IsFatal)
			assert.Equal(t, map[string]bool{"0000:03:00": true}, cardAnomalyLatch(t, check))
		})
	}
}
