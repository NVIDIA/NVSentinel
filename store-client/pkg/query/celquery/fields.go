// Copyright (c) 2026, NVIDIA CORPORATION.  All rights reserved.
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

package celquery

import (
	"fmt"

	"github.com/nvidia/nvsentinel/data-models/pkg/protos"
)

// fieldKind is how a field of a stored event is held, and so how a condition reads it.
type fieldKind int

const (
	kindString       fieldKind = iota // a proto3 string: a missing value reads as ""
	kindBool                          // a proto3 bool of the health event: a missing value reads as false
	kindStatusBool                    // a bool of the event status: a missing value reads as false
	kindEnum                          // a proto3 enum, stored as its number: a missing value reads as 0
	kindErrorCode0                    // the first error code: null when errorCode is missing or empty
	kindEntityFirst                   // the first value of the entities of a type: null when there is none
	kindRegisterLast                  // the last value of a register entity: null when there is none
)

// nullable reports whether a value of the kind can be null, so that it compares with the null literal.
func (k fieldKind) nullable() bool {
	return k == kindErrorCode0 || k == kindEntityFirst || k == kindRegisterLast
}

// storedField is one entry of the field table: a field of a stored event, e in a filter, with its storage on
// each datastore (ADR-066, "CEL vocabulary").
type storedField struct {
	cel   string
	kind  fieldKind
	mongo string // the MongoDB path
	sql   string // the PostgreSQL expression, as text
	enum  map[string]int32

	entityType string // for kindEntityFirst and kindRegisterLast
}

const (
	pgEvent    = "document->'healthevent'"
	pgEntities = pgEvent + "->'entitiesImpacted'"
	mgEntities = "healthevent.entitiesimpacted"
	mgErrors   = "healthevent.errorcode"
	pgErrors   = pgEvent + "->'errorCode'"
)

// pgKey reads a key of the PostgreSQL health event document as text.
func pgKey(key string) string {
	return fmt.Sprintf("%s->>'%s'", pgEvent, key)
}

// pgDualKey reads a key that PostgreSQL documents hold in camelCase or in lowercase, as mongoFieldToJSONB in
// store-client/pkg/query does.
func pgDualKey(camel, lower string) string {
	return fmt.Sprintf("COALESCE(%s, %s)", pgKey(camel), pgKey(lower))
}

// Field names of the vocabulary that a filter can read.
const (
	fieldAgent              = "agent"
	fieldCheckName          = "checkName"
	fieldComponentClass     = "componentClass"
	fieldNodeName           = "nodeName"
	fieldIsFatal            = "isFatal"
	fieldIsHealthy          = "isHealthy"
	fieldRecommendedAction  = "recommendedAction"
	fieldProcessingStrategy = "processingStrategy"
	fieldErrorCode          = "errorCode"
)

// scalarFields are the fields of e that a filter can compare. The node of the event is the implicit scope of
// every query, so it is not here.
var scalarFields = named(map[string]*storedField{
	fieldAgent: {kind: kindString, mongo: "healthevent.agent", sql: pgKey(fieldAgent)},
	fieldCheckName: {
		kind: kindString, mongo: "healthevent.checkname", sql: pgDualKey(fieldCheckName, "checkname"),
	},
	fieldComponentClass: {
		kind: kindString, mongo: "healthevent.componentclass", sql: pgDualKey(fieldComponentClass, "componentclass"),
	},
	fieldIsFatal:   {kind: kindBool, mongo: "healthevent.isfatal", sql: pgKey(fieldIsFatal)},
	fieldIsHealthy: {kind: kindBool, mongo: "healthevent.ishealthy", sql: pgKey(fieldIsHealthy)},
	fieldRecommendedAction: {
		kind: kindEnum, mongo: "healthevent.recommendedaction", sql: pgKey(fieldRecommendedAction),
		enum: protos.RecommendedAction_value,
	},
	fieldProcessingStrategy: {
		kind: kindEnum, mongo: "healthevent.processingstrategy", sql: pgKey(fieldProcessingStrategy),
		enum: protos.ProcessingStrategy_value,
	},
})

// named sets the CEL name of each field to its key.
func named(fields map[string]*storedField) map[string]*storedField {
	for name, f := range fields {
		f.cel = name
	}

	return fields
}

// statusFaultRemediated is e.status.faultRemediated. MongoDB stores it as a BoolValue wrapper, and older
// documents as a plain bool. PostgreSQL keeps it in the fault_remediated column.
var statusFaultRemediated = &storedField{
	cel: "status.faultRemediated", kind: kindStatusBool, mongo: "healtheventstatus.faultremediated",
	sql: "fault_remediated",
}

var errorCode0 = &storedField{cel: "errorCode[0]", kind: kindErrorCode0, mongo: mgErrors + ".0", sql: pgErrors + "->>0"}

func entityField(entityType string) *storedField {
	return &storedField{cel: fmt.Sprintf("entity('%s')", entityType), kind: kindEntityFirst, entityType: entityType}
}

func registerField(name string) *storedField {
	return &storedField{cel: fmt.Sprintf("register('%s')", name), kind: kindRegisterLast, entityType: name}
}

// registerNames are the names that register() accepts.
var registerNames = map[string]bool{
	"REG0": true, "REG1": true, "REG2": true, "REG3": true, "REG4": true, "REG5": true, "REG6": true,
}

// eventField is a field of the trigger, event in a filter, that a filter can read as a constant.
type eventField struct {
	kind valueKind
	read func(ev *protos.HealthEvent) any
}

var eventFields = map[string]eventField{
	fieldAgent:          {valString, func(ev *protos.HealthEvent) any { return ev.GetAgent() }},
	fieldCheckName:      {valString, func(ev *protos.HealthEvent) any { return ev.GetCheckName() }},
	fieldComponentClass: {valString, func(ev *protos.HealthEvent) any { return ev.GetComponentClass() }},
	fieldNodeName:       {valString, func(ev *protos.HealthEvent) any { return ev.GetNodeName() }},
	fieldIsFatal:        {valBool, func(ev *protos.HealthEvent) any { return ev.GetIsFatal() }},
	fieldIsHealthy:      {valBool, func(ev *protos.HealthEvent) any { return ev.GetIsHealthy() }},
	fieldRecommendedAction: {
		valEnum, func(ev *protos.HealthEvent) any { return ev.GetRecommendedAction().String() },
	},
	fieldProcessingStrategy: {
		valEnum, func(ev *protos.HealthEvent) any { return ev.GetProcessingStrategy().String() },
	},
}

// entityValues returns the values of the entities of a type of the trigger, in event order.
func entityValues(ev *protos.HealthEvent, entityType string) []string {
	var values []string

	for _, e := range ev.GetEntitiesImpacted() {
		if e.GetEntityType() == entityType {
			values = append(values, e.GetEntityValue())
		}
	}

	return values
}
