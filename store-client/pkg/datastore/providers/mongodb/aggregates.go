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

package mongodb

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

type m = map[string]any

const eventTime = "$" + fieldEventTime

// MongoDB operators and the fields of the aggregation pipelines.
const (
	opAnd             = "$and"
	opCond            = "$cond"
	opEq              = "$eq"
	opGte             = "$gte"
	opGroup           = "$group"
	opIfNull          = "$ifNull"
	opLte             = "$lte"
	opMatch           = "$match"
	opMax             = "$max"
	opNe              = "$ne"
	opOr              = "$or"
	opSet             = "$set"
	opSetWindowFields = "$setWindowFields"
	opSubtract        = "$subtract"
	opSum             = "$sum"
	refID             = "$_id"
	refTargets        = "$targets"
	keyCase           = "case"
	keyThen           = "then"
	keyInput          = "input"
	keyOutput         = "output"
	keySticky         = "sticky"
	keyTargets        = "targets"
)

// mongoKey is the aggregation expression of a key, which is null when the event has no value for it.
func mongoKey(k datastore.HistoryKey) any {
	if k.Kind == datastore.KeyErrorCode0 {
		return m{opIfNull: []any{m{"$arrayElemAt": []any{"$healthevent.errorcode", 0}}, nil}}
	}

	values := m{"$map": m{
		keyInput: m{"$filter": m{
			keyInput: m{opIfNull: []any{"$healthevent.entitiesimpacted", []any{}}},
			"cond":   m{opEq: []any{"$$this.entitytype", k.EntityType}},
		}},
		"in": "$$this.entityvalue",
	}}

	return m{opIfNull: []any{m{"$arrayElemAt": []any{values, 0}}, nil}}
}

// aggregateOne runs a pipeline that returns at most one document, and decodes it into out. It reports whether
// the pipeline returned one.
func (h *MongoHealthEventStore) aggregateOne(ctx context.Context, what string, pipeline []any, out any) (bool, error) {
	var results []bson.Raw
	if err := h.aggregateAll(ctx, what, pipeline, &results); err != nil || len(results) == 0 {
		return false, err
	}

	if err := bson.Unmarshal(results[0], out); err != nil {
		return false, datastore.NewQueryError(datastore.ProviderMongoDB, "failed to decode "+what, err)
	}

	return true, nil
}

func (h *MongoHealthEventStore) aggregateAll(ctx context.Context, what string, pipeline []any, out any) error {
	cursor, err := h.databaseClient.Aggregate(ctx, pipeline)
	if err != nil {
		return datastore.NewQueryError(datastore.ProviderMongoDB, "failed to "+what, err)
	}

	if err := cursor.All(ctx, out); err != nil {
		return datastore.NewQueryError(datastore.ProviderMongoDB, "failed to read "+what, err)
	}

	return nil
}

// CountDistinctHealthEvents counts the distinct values of keys among the candidates without a null key value.
func (h *MongoHealthEventStore) CountDistinctHealthEvents(
	ctx context.Context, q datastore.HealthEventHistoryQuery, keys []datastore.HistoryKey,
) (int64, error) {
	if err := q.Validate(); err != nil {
		return 0, err
	}

	if len(keys) == 0 {
		return 0, errors.New("distinct query: no key")
	}

	exprs := make([]any, len(keys))
	for i, k := range keys {
		exprs[i] = mongoKey(k)
	}

	var out struct{ N int64 }

	_, err := h.aggregateOne(ctx, "count distinct health event history", []any{
		m{opMatch: historyFilter(q)},
		m{"$project": m{"k": exprs}},
		m{opMatch: m{"k": m{opNe: nil}}}, // no element of k is null
		m{opGroup: m{fieldDocumentID: "$k"}},
		m{"$count": "n"},
	}, &out)

	return out.N, err
}

// CountHealthEventBursts groups the candidates by second in a $facet, which also counts the target candidates
// of each second with a $match, then walks the seconds in time order with $setWindowFields.
func (h *MongoHealthEventStore) CountHealthEventBursts(
	ctx context.Context, q datastore.HealthEventHistoryQuery, b datastore.BurstsQuery,
) (datastore.BurstsResult, error) {
	if err := q.Validate(); err != nil {
		return datastore.BurstsResult{}, err
	}

	targets := []any{}
	if b.Target != nil {
		targets = append(targets, m{opMatch: b.Target.ToMongo()})
	}

	targets = append(targets, m{opGroup: m{fieldDocumentID: eventTime, "n": m{opSum: 1}}})

	codes := make([]any, len(b.StickyCodes))
	for i, c := range b.StickyCodes {
		codes[i] = c
	}

	sticky := m{"$in": []any{mongoKey(datastore.HistoryKey{Kind: datastore.KeyErrorCode0}), codes}}
	asSeconds := func(input string, stickyField, n any) m {
		return m{"$map": m{keyInput: input, "in": m{"sec": "$$this._id", keySticky: stickyField, "n": n}}}
	}

	// joined marks a sticky second that continued its burst over a gap.
	stickyJoin := m{opAnd: []any{"$sticky", m{opNe: []any{"$lastSticky", nil}},
		m{opLte: []any{m{opSubtract: []any{refID, "$lastSticky"}}, int64(b.StickyWindow.Seconds())}}}}
	overGap := m{"$gt": []any{m{opSubtract: []any{refID, "$prev"}}, int64(b.Gap.Seconds())}}

	pipeline := []any{
		m{opMatch: historyFilter(q)},
		m{"$facet": m{
			"seconds":  []any{m{opGroup: m{fieldDocumentID: eventTime, keySticky: m{opMax: sticky}}}},
			keyTargets: targets,
		}},
		m{"$project": m{"s": m{"$concatArrays": []any{
			asSeconds("$seconds", "$$this.sticky", 0), asSeconds(refTargets, false, "$$this.n"),
		}}}},
		m{"$unwind": "$s"},
		m{opGroup: m{fieldDocumentID: "$s.sec", keySticky: m{opMax: "$s.sticky"}, keyTargets: m{opSum: "$s.n"}}},
		m{opSetWindowFields: m{"sortBy": m{fieldDocumentID: 1}, keyOutput: m{
			"prev": m{"$shift": m{keyOutput: refID, "by": -1}},
			"lastSticky": m{
				opMax:    m{opCond: []any{"$sticky", refID, nil}},
				"window": m{"documents": []any{"unbounded", -1}},
			},
		}}},
		m{opSet: m{
			"start": m{"$switch": m{"default": 0, "branches": []any{
				m{keyCase: m{opEq: []any{"$prev", nil}}, keyThen: 1},
				m{keyCase: stickyJoin, keyThen: 0},
				m{keyCase: overGap, keyThen: 1},
			}}},
			"joined": m{opAnd: []any{stickyJoin, overGap}},
		}},
		m{opSetWindowFields: m{"sortBy": m{fieldDocumentID: 1}, keyOutput: m{
			"burst": m{opSum: "$start", "window": m{"documents": []any{"unbounded", "current"}}},
		}}},
	}

	pipeline = append(pipeline, burstKeys(b)...)
	pipeline = append(pipeline,
		m{opGroup: m{fieldDocumentID: "$key", keyTargets: m{opSum: refTargets}}},
		m{"$sort": m{fieldDocumentID: -1}},
		m{opGroup: m{
			fieldDocumentID: nil,
			"bursts":        m{opSum: m{opCond: []any{m{"$gt": []any{refTargets, 0}}, 1, 0}}},
			"latest":        m{"$first": refTargets},
		}},
	)

	var out struct{ Bursts, Latest int64 }

	_, err := h.aggregateOne(ctx, "count health event bursts", pipeline, &out)

	return datastore.BurstsResult{Bursts: out.Bursts, LatestTargets: out.Latest}, err
}

// burstKeys sets key: the second that the burst starts at, or that its slice starts at when SplitStickyRuns
// splits it.
func burstKeys(b datastore.BurstsQuery) []any {
	const burstStart = "$burstStart"

	start := m{opSetWindowFields: m{"partitionBy": "$burst", keyOutput: m{
		"burstStart": m{"$min": refID}, "split": m{opMax: "$joined"},
	}}}
	if !b.SplitStickyRuns {
		return []any{start, m{opSet: m{"key": burstStart}}}
	}

	window := int64(b.StickyWindow.Seconds())
	slice := m{"$add": []any{burstStart, m{"$multiply": []any{
		m{"$floor": m{"$divide": []any{m{opSubtract: []any{refID, burstStart}}, window}}}, window,
	}}}}

	return []any{start, m{opSet: m{"key": m{opCond: []any{"$split", slice, burstStart}}}}}
}

// CountSoloGroups reads the groups of the candidates, then runs the look-up of each group: the newest second of
// each state key among the events that satisfy Others, then whether an active event is in one of those seconds.
func (h *MongoHealthEventStore) CountSoloGroups(
	ctx context.Context, q datastore.HealthEventHistoryQuery, s datastore.SoloQuery,
) (int64, error) {
	if err := q.Validate(); err != nil {
		return 0, err
	}

	if err := s.Validate(q); err != nil {
		return 0, err
	}

	var groups []struct {
		ID string `bson:"_id"`
	}

	if err := h.aggregateAll(ctx, "read the solo groups", []any{
		m{opMatch: historyFilter(q)},
		m{opGroup: m{fieldDocumentID: mongoKey(s.GroupBy)}},
		m{opMatch: m{fieldDocumentID: m{opNe: nil}}},
	}, &groups); err != nil {
		return 0, err
	}

	var trigger any = q.TriggerID
	if id, err := bson.ObjectIDFromHex(q.TriggerID); err == nil {
		trigger = id
	}

	var solo int64

	for _, group := range groups {
		active, err := h.soloGroupActive(ctx, q, s, group.ID, trigger)
		if err != nil {
			return 0, err
		}

		if !active {
			solo++
		}
	}

	return solo, nil
}

func (h *MongoHealthEventStore) soloGroupActive(
	ctx context.Context, q datastore.HealthEventHistoryQuery, s datastore.SoloQuery, group string, trigger any,
) (bool, error) {
	lookup := q
	lookup.Condition = s.Others(group)
	filter := m{opAnd: []any{historyFilter(lookup), m{fieldDocumentID: m{opNe: trigger}}}}
	state := mongoKey(s.StateKey)

	var newest []struct {
		Key any   `bson:"_id"`
		Sec int64 `bson:"sec"`
	}

	if err := h.aggregateAll(ctx, "run the solo look-up", []any{
		m{opMatch: filter},
		m{opGroup: m{fieldDocumentID: state, "sec": m{opMax: eventTime}}},
	}, &newest); err != nil || len(newest) == 0 {
		return false, err
	}

	inNewest := make([]any, len(newest))
	for i, n := range newest {
		inNewest[i] = m{"$expr": m{opAnd: []any{
			m{opEq: []any{state, m{"$literal": n.Key}}}, m{opEq: []any{eventTime, n.Sec}},
		}}}
	}

	count, err := h.databaseClient.CountDocuments(ctx,
		m{opAnd: []any{filter, s.Active.ToMongo(), m{opOr: inNewest}}}, nil)
	if err != nil {
		return false, datastore.NewQueryError(datastore.ProviderMongoDB, "failed to run the solo look-up", err)
	}

	return count > 0, nil
}
