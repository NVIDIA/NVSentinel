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
	kindString      fieldKind = iota // a proto3 string: a missing value reads as ""
	kindBool                         // a proto3 bool of the health event: a missing value reads as false
	kindStatusBool                   // a bool of the event status: a missing value reads as false
	kindErrorCode0                   // the first error code: null when errorCode is missing or empty
	kindEntityFirst                  // the first value of the entities of a type: null when there is none
	kindEntityLast                   // the last value of the entities of a type, a register: null when there is none
)

// nullable reports whether a value of the kind can be null, so that it compares with the null literal.
func (k fieldKind) nullable() bool {
	return k == kindErrorCode0 || k == kindEntityFirst || k == kindEntityLast
}

// storedField is one entry of the field table: a field of a stored event, e in a filter, with its storage on
// each datastore (ADR-066, "CEL vocabulary").
type storedField struct {
	cel   string
	kind  fieldKind
	mongo string // the MongoDB path
	sql   string // the PostgreSQL expression, as text

	entityType string // for kindEntityFirst and kindEntityLast
}

const (
	pgKeyEvent     = "healthevent"
	pgKeyEntities  = "entitiesImpacted"
	pgKeyErrorCode = "errorCode"
	pgEvent        = "document->'" + pgKeyEvent + "'"
	pgEntities     = pgEvent + "->'" + pgKeyEntities + "'"
	mgEntities     = "healthevent.entitiesimpacted"
	mgErrors       = "healthevent.errorcode"
	pgErrors       = pgEvent + "->'" + pgKeyErrorCode + "'"
)

// pgKey reads a key of the PostgreSQL health event document as text.
func pgKey(key string) string {
	return fmt.Sprintf("%s->>'%s'", pgEvent, key)
}

// pgDualKey reads a key that PostgreSQL documents hold in lowercase or in camelCase. It reads the lowercase key
// first, as mongoFieldToJSONB in store-client/pkg/query and the expression indexes of the schema do, so that the
// expression matches those indexes.
func pgDualKey(camel, lower string) string {
	return fmt.Sprintf("COALESCE(%s, %s)", pgKey(lower), pgKey(camel))
}

// Field names of the vocabulary that a filter can read.
const (
	fieldAgent     = "agent"
	fieldCheckName = "checkName"
	fieldNodeName  = "nodeName"
	fieldIsFatal   = "isFatal"
	fieldIsHealthy = "isHealthy"
	fieldErrorCode = "errorCode"
)

// scalarFields are the fields of e that a filter can compare: the fields that the default rules read. The node
// of the event is the implicit scope of every query, so it is not here. A field joins the table when a rule needs
// it, because a rule that reads a field keeps it in the vocabulary for good.
var scalarFields = named(map[string]*storedField{
	fieldAgent: {kind: kindString, mongo: "healthevent.agent", sql: pgKey(fieldAgent)},
	fieldCheckName: {
		kind: kindString, mongo: "healthevent.checkname", sql: pgDualKey(fieldCheckName, "checkname"),
	},
	fieldIsFatal:   {kind: kindBool, mongo: "healthevent.isfatal", sql: pgKey(fieldIsFatal)},
	fieldIsHealthy: {kind: kindBool, mongo: "healthevent.ishealthy", sql: pgKey(fieldIsHealthy)},
})

// named sets the CEL name of each field to its key.
func named(fields map[string]*storedField) map[string]*storedField {
	for name, f := range fields {
		f.cel = name
	}

	return fields
}

// statusFaultRemediated is e.status.faultRemediated. MongoDB stores it as a BoolValue wrapper, and reads only
// its value, as the MultipleRemediations stage rule does and its index expects. PostgreSQL keeps it in the
// fault_remediated column.
var statusFaultRemediated = &storedField{
	cel: "status.faultRemediated", kind: kindStatusBool, mongo: "healtheventstatus.faultremediated.value",
	sql: "fault_remediated",
}

var errorCode0 = &storedField{cel: "errorCode[0]", kind: kindErrorCode0, mongo: mgErrors + ".0", sql: pgErrors + "->>0"}

func entityField(entityType string) *storedField {
	return &storedField{cel: fmt.Sprintf("entity('%s')", entityType), kind: kindEntityFirst, entityType: entityType}
}

// registerField is e.register(R): the last value of the register entity R, as celevent reads it.
func registerField(name string) *storedField {
	return &storedField{cel: fmt.Sprintf("register('%s')", name), kind: kindEntityLast, entityType: name}
}

// eventField is a field of the trigger, event in a filter, that a filter can read as a constant.
type eventField struct {
	kind valueKind
	read func(ev *protos.HealthEvent) any
}

var eventFields = map[string]eventField{
	fieldAgent:     {valString, func(ev *protos.HealthEvent) any { return ev.GetAgent() }},
	fieldCheckName: {valString, func(ev *protos.HealthEvent) any { return ev.GetCheckName() }},
	fieldNodeName:  {valString, func(ev *protos.HealthEvent) any { return ev.GetNodeName() }},
	fieldIsFatal:   {valBool, func(ev *protos.HealthEvent) any { return ev.GetIsFatal() }},
	fieldIsHealthy: {valBool, func(ev *protos.HealthEvent) any { return ev.GetIsHealthy() }},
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
