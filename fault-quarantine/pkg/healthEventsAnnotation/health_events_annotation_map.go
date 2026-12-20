// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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

package healthEventsAnnotation

import (
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
	"google.golang.org/protobuf/proto"
)

// EventKey represents the identifying fields of a HealthEvent for entity-level matching
// IMPORTANT: This struct is used ONLY for matching/comparison.
// The full event details (including IsFatal, IsHealthy, ErrorCodes, Message) are stored
// in the annotation for visibility, but matching only uses these identifying fields.
type HealthEventKey struct {
	Agent          string // e.g., "gpu-health-monitor"
	ComponentClass string // e.g., "GPU"
	CheckName      string // e.g., "GpuXidError"
	NodeName       string // e.g., "node-123"
	// Entity-specific fields for granular tracking
	EntityType  string // e.g., "GPU", "NIC"
	EntityValue string // e.g., "1", "eth0"
	// ErrorCode scopes the key to a specific code; empty matches any.
	ErrorCode string // e.g., "163"
	// Version is included in the key to distinguish between different versions of the same event
	Version uint32 // e.g., 1
}

// HealthEventsAnnotationMap represents a collection of unique health events
type HealthEventsAnnotationMap struct {
	Events map[HealthEventKey]*protos.HealthEvent
}

// NewHealthEventsAnnotationMap creates a new HealthEventsAnnotationMap instance
func NewHealthEventsAnnotationMap() *HealthEventsAnnotationMap {
	return &HealthEventsAnnotationMap{
		Events: make(map[HealthEventKey]*protos.HealthEvent),
	}
}

// CreateEventKeyForEntity creates a comparable key for a specific entity in a HealthEvent.
// ErrorCode is left empty; use createEventKeys for per-(entity, errorCode) fan-out.
func CreateEventKeyForEntity(
	event *protos.HealthEvent,
	entity *protos.Entity,
) HealthEventKey {
	key := HealthEventKey{
		Agent:          event.Agent,
		ComponentClass: event.ComponentClass,
		CheckName:      event.CheckName,
		NodeName:       event.NodeName,
		Version:        event.Version,
	}

	// Add entity-specific information if provided
	if entity != nil {
		key.EntityType = entity.EntityType
		key.EntityValue = entity.EntityValue
	}

	return key
}

// createEventKeys creates keys for all (entity, errorCode) pairs in a HealthEvent.
// Either dimension may be empty; an empty ErrorCode key matches any stored code.
func createEventKeys(event *protos.HealthEvent) []HealthEventKey {
	entities := event.EntitiesImpacted
	errorCodes := event.ErrorCode

	if len(entities) == 0 {
		return createCheckLevelKeys(event, errorCodes)
	}

	return createEntityKeys(event, entities, errorCodes)
}

func createCheckLevelKeys(event *protos.HealthEvent, errorCodes []string) []HealthEventKey {
	if len(errorCodes) == 0 {
		return []HealthEventKey{CreateEventKeyForEntity(event, nil)}
	}

	keys := make([]HealthEventKey, 0, len(errorCodes))
	for _, code := range errorCodes {
		key := CreateEventKeyForEntity(event, nil)
		key.ErrorCode = code
		keys = append(keys, key)
	}

	return keys
}

func createEntityKeys(
	event *protos.HealthEvent,
	entities []*protos.Entity,
	errorCodes []string,
) []HealthEventKey {
	if len(errorCodes) == 0 {
		keys := make([]HealthEventKey, 0, len(entities))
		for _, entity := range entities {
			keys = append(keys, CreateEventKeyForEntity(event, entity))
		}

		return keys
	}

	keys := make([]HealthEventKey, 0, eventKeysCapacity(len(entities), len(errorCodes)))

	for _, entity := range entities {
		for _, code := range errorCodes {
			key := CreateEventKeyForEntity(event, entity)
			key.ErrorCode = code
			keys = append(keys, key)
		}
	}

	return keys
}

func eventKeysCapacity(entityCount, errorCodeCount int) int {
	if entityCount == 0 || errorCodeCount == 0 {
		return 0
	}

	if entityCount > math.MaxInt/errorCodeCount {
		return 0
	}

	return entityCount * errorCodeCount
}

// AddOrUpdateEvent adds a health event for each impacted entity.
// Returns true if at least one entity was added or an existing entry's
// RecommendedAction was refreshed.
func (he *HealthEventsAnnotationMap) AddOrUpdateEvent(event *protos.HealthEvent) bool {
	return he.AddOrUpdateEventFiltered(event, nil)
}

// AddOrUpdateEventFiltered applies only effect keys accepted by keep. When a
// compound event is partially accepted, or a key that another stored event
// still covers is overwritten, the stored events are compacted into exact
// rectangular projections so JSON round trips cannot recreate effects now
// owned by a different event, without expanding one annotation payload per key.
func (he *HealthEventsAnnotationMap) AddOrUpdateEventFiltered(
	event *protos.HealthEvent,
	keep func(HealthEventKey) bool,
) bool {
	keys := createEventKeys(event)
	partial := false

	if keep != nil {
		kept := keys[:0]
		for _, key := range keys {
			if keep(key) {
				kept = append(kept, key)
			}
		}

		partial = len(kept) != len(keys)
		keys = kept
	}

	updated, replaced := he.addEventKeys(event, keys)
	if updated && (partial || replaced) && len(he.Events) > 0 {
		// The keys that still point at an older compound event must no longer
		// serialize effects now owned by the replacement, or the last event
		// written by UnmarshalJSON would decide which action survives.
		he.compactStoredValues()
	}

	return updated
}

// addEventKeys stores event under keys that are missing, that carry a different
// RecommendedAction or escalation ladder (SameAction), or that belong to a fault
// with other entities or other identity entities. Matching ignores
// RecommendedAction, so an escalated remediation must overwrite the stored event
// or consumers keep the stale action. A repeat that lists detailEntities, of a
// fault stored without them, overwrites it so that its recovery can clear it. A
// key that a new fault shares
// with an older fault, such as the PCI address of a GPU that moved to another
// index, moves to the new fault, so that a recovery for the older fault's
// entities cannot remove it. replaced reports whether an existing entry was
// overwritten.
func (he *HealthEventsAnnotationMap) addEventKeys(
	event *protos.HealthEvent,
	keys []HealthEventKey,
) (updated, replaced bool) {
	for _, key := range keys {
		existing, exists := he.Events[key]
		if !exists || !SameAction(existing, event) || !sameFaultEntities(existing, event) ||
			!sameIdentityEntities(existing, event) {
			he.Events[key] = event
			updated = true
			replaced = replaced || exists
		}
	}

	return updated, replaced
}

// Holds reports whether the map holds each key of event (ADR-067). A key is held when its entry has the recommended
// action of event, as in addEventKeys. The key is also held when newer reports that its entry is at least as new as
// event. An older entry with another action does not hold its key, so that a changed action replaces the entry.
func (he *HealthEventsAnnotationMap) Holds(event *protos.HealthEvent, newer func(entry *protos.HealthEvent) bool) bool {
	for _, key := range createEventKeys(event) {
		entry, ok := he.Events[key]
		if !ok || (!SameAction(entry, event) && !newer(entry)) {
			return false
		}
	}

	return true
}

// SameAction reports whether two events have the same recommended action and the same escalation ladder. A
// changed ladder, like a changed action, replaces the stored entry.
func SameAction(a, b *protos.HealthEvent) bool {
	return a.GetRecommendedAction() == b.GetRecommendedAction() &&
		slices.Equal(a.GetEscalationActions(), b.GetEscalationActions())
}

type annotationRectangle struct {
	keys       []HealthEventKey
	entities   []HealthEventKey
	errorCodes []string
}

func projectEventForRectangle(
	event *protos.HealthEvent,
	rectangle annotationRectangle,
) *protos.HealthEvent {
	projected := proto.Clone(event).(*protos.HealthEvent)
	if len(rectangle.entities) < len(event.EntitiesImpacted) {
		// Only a projection that drops entities needs a second copy of the original identity.
		recordFaultEntities(projected)
	}

	if len(rectangle.entities) == 1 &&
		rectangle.entities[0].EntityType == "" && rectangle.entities[0].EntityValue == "" {
		projected.EntitiesImpacted = nil
	} else {
		projected.EntitiesImpacted = make([]*protos.Entity, 0, len(rectangle.entities))
		for _, entity := range rectangle.entities {
			projected.EntitiesImpacted = append(projected.EntitiesImpacted, &protos.Entity{
				EntityType: entity.EntityType, EntityValue: entity.EntityValue,
			})
		}
	}

	if len(rectangle.errorCodes) == 1 && rectangle.errorCodes[0] == "" &&
		!slices.Contains(event.GetErrorCode(), "") {
		projected.ErrorCode = nil
	} else {
		projected.ErrorCode = rectangle.errorCodes
	}

	return projected
}

func (he *HealthEventsAnnotationMap) compactStoredValues() {
	keysByEvent := make(map[*protos.HealthEvent][]HealthEventKey)
	for key, event := range he.Events {
		keysByEvent[event] = append(keysByEvent[event], key)
	}

	for event, keys := range keysByEvent {
		for _, rectangle := range compactAnnotationRectangles(keys) {
			projected := projectEventForRectangle(event, rectangle)
			for _, key := range rectangle.keys {
				he.Events[key] = projected
			}
		}
	}
}

func compactAnnotationRectangles(keys []HealthEventKey) []annotationRectangle {
	rows := annotationRowRectangles(keys)

	columns := annotationColumnRectangles(keys)
	if len(columns) < len(rows) {
		return columns
	}

	return rows
}

func annotationRowRectangles(keys []HealthEventKey) []annotationRectangle {
	byEntity := make(map[string][]HealthEventKey)
	for _, key := range keys {
		byEntity[annotationEntityKey(key)] = append(byEntity[annotationEntityKey(key)], key)
	}

	byCodes := make(map[string]*annotationRectangle)

	for _, rowKeys := range byEntity {
		sort.Slice(rowKeys, func(i, j int) bool { return rowKeys[i].ErrorCode < rowKeys[j].ErrorCode })

		codes := make([]string, 0, len(rowKeys))
		for _, key := range rowKeys {
			codes = append(codes, key.ErrorCode)
		}

		groupKey := annotationStringsKey(codes)

		rectangle := byCodes[groupKey]
		if rectangle == nil {
			rectangle = &annotationRectangle{errorCodes: codes}
			byCodes[groupKey] = rectangle
		}

		rectangle.keys = append(rectangle.keys, rowKeys...)
		rectangle.entities = append(rectangle.entities, rowKeys[0])
	}

	return sortedAnnotationRectangles(byCodes)
}

func annotationColumnRectangles(keys []HealthEventKey) []annotationRectangle {
	byCode := make(map[string][]HealthEventKey)
	for _, key := range keys {
		byCode[key.ErrorCode] = append(byCode[key.ErrorCode], key)
	}

	byEntities := make(map[string]*annotationRectangle)

	for code, columnKeys := range byCode {
		sort.Slice(columnKeys, func(i, j int) bool {
			return annotationEntityKey(columnKeys[i]) < annotationEntityKey(columnKeys[j])
		})

		entityKeys := make([]string, 0, len(columnKeys))
		for _, key := range columnKeys {
			entityKeys = append(entityKeys, annotationEntityKey(key))
		}

		groupKey := annotationStringsKey(entityKeys)

		rectangle := byEntities[groupKey]
		if rectangle == nil {
			rectangle = &annotationRectangle{entities: append([]HealthEventKey(nil), columnKeys...)}
			byEntities[groupKey] = rectangle
		}

		rectangle.keys = append(rectangle.keys, columnKeys...)
		rectangle.errorCodes = append(rectangle.errorCodes, code)
	}

	return sortedAnnotationRectangles(byEntities)
}

func sortedAnnotationRectangles(groups map[string]*annotationRectangle) []annotationRectangle {
	groupKeys := make([]string, 0, len(groups))
	for key := range groups {
		groupKeys = append(groupKeys, key)
	}

	sort.Strings(groupKeys)

	result := make([]annotationRectangle, 0, len(groupKeys))
	for _, key := range groupKeys {
		rectangle := groups[key]
		sort.Strings(rectangle.errorCodes)
		sort.Slice(rectangle.entities, func(i, j int) bool {
			return annotationEntityKey(rectangle.entities[i]) < annotationEntityKey(rectangle.entities[j])
		})
		result = append(result, *rectangle)
	}

	return result
}

func annotationEntityKey(key HealthEventKey) string {
	return annotationStringsKey([]string{key.EntityType, key.EntityValue})
}

func annotationStringsKey(values []string) string {
	var key strings.Builder
	for _, value := range values {
		fmt.Fprintf(&key, "%d:", len(value))
		key.WriteString(value)
	}

	return key.String()
}

// GetEvent checks if any entity from the event exists in the map
// Returns the stored event for the first matching entity
// If the event has no entities (empty EntitiesImpacted), it performs check-level matching
// to find any stored event with the same Agent/ComponentClass/CheckName/Version
//
// Empty incoming ErrorCode matches any stored code; non-empty matches only listed codes.
func (he *HealthEventsAnnotationMap) GetEvent(
	event *protos.HealthEvent,
) (*protos.HealthEvent, bool) {
	if storedEvent, ok := he.findFirstMatch(event); ok {
		return storedEvent, true
	}

	// If no entities in incoming event (check-level event), do check-level matching
	// This handles cases where healthy events don't specify entities but mean "all entities for this check are healthy"
	if len(event.EntitiesImpacted) == 0 {
		return he.getEventByCheck(event)
	}

	return nil, false
}

func (he *HealthEventsAnnotationMap) findFirstMatch(event *protos.HealthEvent) (*protos.HealthEvent, bool) {
	for storedKey, storedEvent := range he.Events {
		if keyMatchesEvent(storedKey, storedEvent, event) {
			return storedEvent, true
		}
	}

	return nil, false
}

// keyMatchesEvent: identifying fields must equal; entity matches if listed
// (or any when none listed); ErrorCode uses the asymmetric rule on GetEvent.
func keyMatchesEvent(storedKey HealthEventKey, storedEvent, event *protos.HealthEvent) bool {
	if storedKey.Agent != event.Agent ||
		storedKey.ComponentClass != event.ComponentClass ||
		storedKey.CheckName != event.CheckName ||
		storedKey.NodeName != event.NodeName ||
		storedKey.Version != event.Version {
		return false
	}

	if !entityMatches(storedKey, storedEvent, event) {
		return false
	}

	if len(event.ErrorCode) > 0 && !errorCodeMatches(storedKey.ErrorCode, event.ErrorCode) {
		return false
	}

	return true
}

// entityMatches: any entity matches when the event lists none. A healthy
// event matches a listed key only when it names every identity entity of the
// fault that owns the key (NamesFaultIdentity), and either names the key's
// entity or the key is a detail entity of that fault. Extra entities in the
// event do not matter, so a recovery that names more than the fault still
// clears it, while a recovery for another device, which names another value
// for one of the fault's entities, does not. This is the rule of Kubernetes
// mode (clears in store-client/pkg/datastore/providers/kubernetes/fault.go,
// ADR-085).
func entityMatches(storedKey HealthEventKey, storedEvent, event *protos.HealthEvent) bool {
	if len(event.EntitiesImpacted) == 0 {
		return true
	}

	if !event.IsHealthy {
		return entityInEvent(storedKey, event)
	}

	return (entityInEvent(storedKey, event) || isDetailKey(storedKey, storedEvent)) &&
		NamesFaultIdentity(event.EntitiesImpacted, storedEvent)
}

// NamesFaultIdentity reports whether entities, the entities of a healthy event, name each identity
// entity of fault, and at least one. The identity entities of a fault are its entities except the
// types that its detailEntities metadata key lists (ADR-067), as in Kubernetes mode.
func NamesFaultIdentity(entities []*protos.Entity, fault *protos.HealthEvent) bool {
	identity := identityEntities(fault)

	return len(identity) > 0 && containsAllEntities(entities, identity)
}

// IsDetailEntityType reports whether fault lists entityType in its detailEntities metadata key.
func IsDetailEntityType(fault *protos.HealthEvent, entityType string) bool {
	for item := range strings.SplitSeq(fault.GetMetadata()[model.MetadataDetailEntities], ",") {
		if item = strings.TrimSpace(item); item != "" && item == entityType {
			return true
		}
	}

	return false
}

// identityEntities returns the entities of fault (faultEntitiesOf) except its detail entities.
func identityEntities(fault *protos.HealthEvent) []*protos.Entity {
	var identity []*protos.Entity

	for _, entity := range faultEntitiesOf(fault) {
		if !IsDetailEntityType(fault, entity.GetEntityType()) {
			identity = append(identity, entity)
		}
	}

	return identity
}

func isDetailKey(key HealthEventKey, storedEvent *protos.HealthEvent) bool {
	return key.EntityType != "" && IsDetailEntityType(storedEvent, key.EntityType)
}

// keyAccepted reports whether keep accepts storedKey. A detail key of a fault goes with the identity of
// that fault: keep must accept the key of each identity entity, with the same error code. So a cold
// start that keeps the identity of a fault for a newer fault also keeps its detail entities.
func keyAccepted(keep func(HealthEventKey) bool, storedKey HealthEventKey, storedEvent *protos.HealthEvent) bool {
	if keep == nil {
		return true
	}

	if !isDetailKey(storedKey, storedEvent) {
		return keep(storedKey)
	}

	for _, entity := range identityEntities(storedEvent) {
		identityKey := storedKey
		identityKey.EntityType, identityKey.EntityValue = entity.GetEntityType(), entity.GetEntityValue()

		if !keep(identityKey) {
			return false
		}
	}

	return true
}

// sameFaultEntities reports whether two stored faults name the same entities, in any order.
func sameFaultEntities(a, b *protos.HealthEvent) bool {
	aEntities, bEntities := faultEntitiesOf(a), faultEntitiesOf(b)

	return containsAllEntities(aEntities, bEntities) && containsAllEntities(bEntities, aEntities)
}

// sameIdentityEntities reports whether two stored faults have the same identity entities, in any order.
func sameIdentityEntities(a, b *protos.HealthEvent) bool {
	aIdentity, bIdentity := identityEntities(a), identityEntities(b)

	return containsAllEntities(aIdentity, bIdentity) && containsAllEntities(bIdentity, aIdentity)
}

// containsAllEntities reports whether entities names every entity of others.
func containsAllEntities(entities, others []*protos.Entity) bool {
	for _, o := range others {
		if !slices.ContainsFunc(entities, func(e *protos.Entity) bool {
			return e.GetEntityType() == o.GetEntityType() && e.GetEntityValue() == o.GetEntityValue()
		}) {
			return false
		}
	}

	return true
}

func entityInEvent(key HealthEventKey, event *protos.HealthEvent) bool {
	for _, e := range event.EntitiesImpacted {
		if e.GetEntityType() == key.EntityType && e.GetEntityValue() == key.EntityValue {
			return true
		}
	}

	return false
}

// faultEntitiesKey stores the entities of a fault that names more than one entity in the event
// metadata. Compaction projects EntitiesImpacted down to the keys an event still owns, so the stored
// entities are the ones the monitor reported. createEventKeys ignores metadata, so a fault-quarantine
// that does not know this key reads the annotation as before.
const faultEntitiesKey = "nvsentinel.dgxc.nvidia.com/fault-entities"

type storedEntity struct {
	EntityType  string `json:"entityType"`
	EntityValue string `json:"entityValue"`
}

// recordFaultEntities saves the original entities on the private copy that compaction is about to
// narrow. A previous projection can already have recorded the full identity.
func recordFaultEntities(event *protos.HealthEvent) {
	if _, ok := event.GetMetadata()[faultEntitiesKey]; ok || event.IsHealthy {
		return
	}

	entities := make([]storedEntity, 0, len(event.EntitiesImpacted))
	for _, e := range event.EntitiesImpacted {
		entities = append(entities, storedEntity{EntityType: e.GetEntityType(), EntityValue: e.GetEntityValue()})
	}

	encoded, err := json.Marshal(entities)
	if err != nil {
		return
	}

	if event.Metadata == nil {
		event.Metadata = make(map[string]string, 1)
	}

	event.Metadata[faultEntitiesKey] = string(encoded)
}

// faultEntitiesOf returns the entities that the monitor reported for a stored fault. It reads the
// entities recorded in metadata first, and falls back to EntitiesImpacted for faults stored without them.
func faultEntitiesOf(event *protos.HealthEvent) []*protos.Entity {
	raw, ok := event.GetMetadata()[faultEntitiesKey]
	if !ok || raw == "" {
		return event.EntitiesImpacted
	}

	var stored []storedEntity
	if err := json.Unmarshal([]byte(raw), &stored); err != nil {
		return event.EntitiesImpacted
	}

	entities := make([]*protos.Entity, 0, len(stored))
	for _, s := range stored {
		entities = append(entities, &protos.Entity{EntityType: s.EntityType, EntityValue: s.EntityValue})
	}

	return entities
}

func errorCodeMatches(stored string, incoming []string) bool {
	return slices.Contains(incoming, stored)
}

// getEventByCheck finds any stored event matching the check (ignoring entities)
// Used for check-level healthy events that clear all entities for a check
func (he *HealthEventsAnnotationMap) getEventByCheck(
	event *protos.HealthEvent,
) (*protos.HealthEvent, bool) {
	for key, storedEvent := range he.Events {
		if key.Agent == event.Agent &&
			key.ComponentClass == event.ComponentClass &&
			key.CheckName == event.CheckName &&
			key.Version == event.Version &&
			key.NodeName == event.NodeName {
			return storedEvent, true
		}
	}

	return nil, false
}

// HasMatchingEntities checks if the event has any entities that match stored events
// (using the same matching rules as GetEvent).
func (he *HealthEventsAnnotationMap) HasMatchingEntities(event *protos.HealthEvent) bool {
	for storedKey, storedEvent := range he.Events {
		if keyMatchesEvent(storedKey, storedEvent, event) {
			return true
		}
	}

	return false
}

// IsEmpty checks if there are no events in the collection
func (he *HealthEventsAnnotationMap) IsEmpty() bool {
	return len(he.Events) == 0
}

// Count returns the number of events in the collection
func (he *HealthEventsAnnotationMap) Count() int {
	return len(he.Events)
}

// RemoveEvent removes all matching entities from the collection
// This is used when a healthy event clears specific entity failures
// If the event has no entities (empty EntitiesImpacted), it removes ALL entities for that check
// This handles check-level healthy events that mean "all entities for this check are healthy"
//
// Matching follows GetEvent's rules: empty incoming ErrorCode clears every code on the entity.
func (he *HealthEventsAnnotationMap) RemoveEvent(event *protos.HealthEvent) int {
	return he.RemoveEventFiltered(event, nil)
}

// RemoveEventFiltered removes only matching stored effect keys accepted by
// keep. This lets cold-start replay a compound recovery without clearing
// identities that have a newer known failure.
func (he *HealthEventsAnnotationMap) RemoveEventFiltered(
	event *protos.HealthEvent,
	keep func(HealthEventKey) bool,
) int {
	// If no entities specified (check-level healthy event), remove all entities for this check
	if len(event.EntitiesImpacted) == 0 {
		return he.removeAllEntitiesForCheck(event, keep)
	}

	keysToRemove := make([]HealthEventKey, 0)

	for storedKey, storedEvent := range he.Events {
		if keyMatchesEvent(storedKey, storedEvent, event) && keyAccepted(keep, storedKey, storedEvent) {
			keysToRemove = append(keysToRemove, storedKey)
		}
	}

	for _, key := range keysToRemove {
		delete(he.Events, key)
	}

	if len(keysToRemove) > 0 && len(he.Events) > 0 {
		he.compactStoredValues()
	}

	return len(keysToRemove)
}

// RemoveIf removes each key for which remove returns true (ADR-067). It compacts the stored events as
// RemoveEventFiltered does, so that a JSON round trip does not restore a removed key. It returns the number of
// keys that it removed.
func (he *HealthEventsAnnotationMap) RemoveIf(remove func(HealthEventKey, *protos.HealthEvent) bool) int {
	var keys []HealthEventKey

	for key, event := range he.Events {
		if remove(key, event) {
			keys = append(keys, key)
		}
	}

	for _, key := range keys {
		delete(he.Events, key)
	}

	if len(keys) > 0 && len(he.Events) > 0 {
		he.compactStoredValues()
	}

	return len(keys)
}

// removeAllEntitiesForCheck removes all entities for a specific check
// Used when a healthy event has no entities, meaning "all entities for this check are healthy"
//
// A non-empty incoming ErrorCode narrows removal to keys with a matching code.
func (he *HealthEventsAnnotationMap) removeAllEntitiesForCheck(
	event *protos.HealthEvent,
	keep func(HealthEventKey) bool,
) int {
	keysToRemove := []HealthEventKey{}

	// Find all keys matching this check (regardless of entity)
	for key := range he.Events {
		if !keyMatchesCheckRecovery(key, event, keep) {
			continue
		}

		keysToRemove = append(keysToRemove, key)
	}

	for _, key := range keysToRemove {
		delete(he.Events, key)
	}

	if len(keysToRemove) > 0 && len(he.Events) > 0 {
		he.compactStoredValues()
	}

	return len(keysToRemove)
}

func keyMatchesCheckRecovery(
	key HealthEventKey,
	event *protos.HealthEvent,
	keep func(HealthEventKey) bool,
) bool {
	if key.Agent != event.Agent ||
		key.ComponentClass != event.ComponentClass ||
		key.CheckName != event.CheckName ||
		key.Version != event.Version ||
		key.NodeName != event.NodeName {
		return false
	}

	if len(event.ErrorCode) > 0 && !errorCodeMatches(key.ErrorCode, event.ErrorCode) {
		return false
	}

	return keep == nil || keep(key)
}

// RemoveEntitiesForCheck removes specific entities for a check
func (he *HealthEventsAnnotationMap) RemoveEntitiesForCheck(event *protos.HealthEvent) {
	keys := createEventKeys(event)
	for _, key := range keys {
		delete(he.Events, key)
	}
}

// GetAllCheckNames returns all unique check names from stored events
func (he *HealthEventsAnnotationMap) GetAllCheckNames() []string {
	checkNamesMap := make(map[string]bool)

	for _, event := range he.Events {
		if event != nil && event.CheckName != "" {
			checkNamesMap[event.CheckName] = true
		}
	}

	checkNames := make([]string, 0, len(checkNamesMap))

	for name := range checkNamesMap {
		checkNames = append(checkNames, name)
	}

	return checkNames
}

// MarshalJSON converts the map to a JSON-serializable format (slice of events)
// Deduplicates events since multiple entity keys may point to the same event object
func (he *HealthEventsAnnotationMap) MarshalJSON() ([]byte, error) {
	// Use a map to deduplicate event pointers
	// Multiple entities can reference the same event object, we only want unique events
	seen := make(map[*protos.HealthEvent]bool)
	events := make([]*protos.HealthEvent, 0, len(he.Events))

	for _, event := range he.Events {
		if !seen[event] {
			seen[event] = true

			events = append(events, event)
		}
	}

	return json.Marshal(events)
}

// UnmarshalJSON reconstructs the map from JSON data (slice of events)
func (he *HealthEventsAnnotationMap) UnmarshalJSON(data []byte) error {
	var events []*protos.HealthEvent
	if err := json.Unmarshal(data, &events); err != nil {
		return fmt.Errorf("failed to unmarshal health events: %w", err)
	}

	// An edit of the annotation can add a null entry, which has no keys. Return an error, as for any other bad value.
	if i := slices.Index(events, nil); i >= 0 {
		return fmt.Errorf("failed to unmarshal health events: entry %d is null", i)
	}

	if he.Events == nil {
		he.Events = make(map[HealthEventKey]*protos.HealthEvent)
	}

	for k := range he.Events {
		delete(he.Events, k)
	}

	for _, event := range events {
		// Re-create entity-level tracking from the stored events
		keys := createEventKeys(event)
		for _, key := range keys {
			he.Events[key] = event
		}
	}

	return nil
}
