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

package postgresql

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/lib/pq"

	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
)

const sqlErrorCode0 = "(document->'healthevent'->'errorCode'->>0)"

// sqlKey is the expression of a key, which is NULL when the event has no value for it. The writer omits an empty
// entityValue, which reads as ”, as MongoDB stores it.
func sqlKey(k datastore.HistoryKey, args *[]any) string {
	if k.Kind == datastore.KeyErrorCode0 {
		return sqlErrorCode0
	}

	*args = append(*args, k.EntityType)

	return fmt.Sprintf("(SELECT COALESCE(x->>'entityValue', '') FROM jsonb_array_elements("+
		"COALESCE(document->'healthevent'->'entitiesImpacted', '[]'::jsonb)) WITH ORDINALITY AS t(x, n) "+
		"WHERE x->>'entityType' = $%d ORDER BY n LIMIT 1)", len(*args))
}

// sqlCondition renders a condition of an aggregate after args, as a boolean that is never NULL.
func sqlCondition(sql string, condArgs []any, args *[]any) string {
	*args = append(*args, condArgs...)
	return "COALESCE((" + sql + "), false)"
}

func (p *PostgreSQLHealthEventStore) queryInt64s(ctx context.Context, what, sql string, args []any,
	dest ...*int64,
) error {
	scan := make([]any, len(dest))
	for i := range dest {
		scan[i] = dest[i]
	}

	if err := p.db.QueryRowContext(ctx, sql, args...).Scan(scan...); err != nil {
		return fmt.Errorf("failed to %s: %w", what, err)
	}

	return nil
}

// CountDistinctHealthEvents counts the distinct values of keys among the candidates without a NULL key value.
func (p *PostgreSQLHealthEventStore) CountDistinctHealthEvents(
	ctx context.Context, q datastore.HealthEventHistoryQuery, keys []datastore.HistoryKey,
) (int64, error) {
	if err := q.Validate(); err != nil {
		return 0, err
	}

	if len(keys) == 0 {
		return 0, errors.New("distinct query: no key")
	}

	where, args := historyWhere(q)
	columns := make([]string, len(keys))
	notNull := make([]string, len(keys))

	for i, k := range keys {
		columns[i] = fmt.Sprintf("%s AS k%d", sqlKey(k, &args), i)
		notNull[i] = fmt.Sprintf("k%d IS NOT NULL", i)
	}

	sql := fmt.Sprintf("SELECT COUNT(*) FROM (SELECT DISTINCT %s FROM health_events WHERE %s) d WHERE %s",
		strings.Join(columns, ", "), where, strings.Join(notNull, " AND "))

	var count int64

	err := p.queryInt64s(ctx, "count distinct health event history", sql, args, &count)

	return count, err
}

// CountHealthEventBursts groups the candidates by second, then walks the seconds in time order with LAG() and a
// running SUM() that starts a burst. The candidates of one second always share a burst.
func (p *PostgreSQLHealthEventStore) CountHealthEventBursts(
	ctx context.Context, q datastore.HealthEventHistoryQuery, b datastore.BurstsQuery,
) (datastore.BurstsResult, error) {
	if err := q.Validate(); err != nil {
		return datastore.BurstsResult{}, err
	}

	where, args := historyWhere(q)

	target := "true"

	if b.Target != nil {
		sql, condArgs, _ := b.Target.ToSQL(len(args) + 1)
		target = sqlCondition(sql, condArgs, &args)
	}

	args = append(args, pq.Array(b.StickyCodes), int64(b.StickyWindow.Seconds()), int64(b.Gap.Seconds()),
		b.SplitStickyRuns)
	codes, stickyWindow, gap, split := len(args)-3, len(args)-2, len(args)-1, len(args)

	// joined marks a sticky second that continued its burst over a gap. g keys each burst, or each slice of a
	// split burst, by the second that it starts at.
	sql := fmt.Sprintf(`WITH s AS (
  SELECT %[1]s AS sec, bool_or(COALESCE(%[2]s = ANY($%[3]d), false)) AS sticky,
    SUM(CASE WHEN %[4]s THEN 1 ELSE 0 END) AS targets
  FROM health_events WHERE %[5]s GROUP BY 1),
w AS (SELECT sec, sticky, targets, LAG(sec) OVER (ORDER BY sec) AS prev,
  MAX(CASE WHEN sticky THEN sec END) OVER (ORDER BY sec ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS last_sticky
  FROM s),
b AS (SELECT sec, targets, SUM(CASE WHEN prev IS NULL THEN 1 WHEN sticky AND sec - last_sticky <= $%[6]d THEN 0
  WHEN sec - prev > $%[7]d THEN 1 ELSE 0 END) OVER (ORDER BY sec) AS burst,
  COALESCE(sticky AND sec - last_sticky <= $%[6]d AND sec - prev > $%[7]d, false) AS joined FROM w),
c AS (SELECT sec, targets, MIN(sec) OVER (PARTITION BY burst) AS start,
  $%[8]d AND bool_or(joined) OVER (PARTITION BY burst) AS split FROM b),
g AS (SELECT CASE WHEN split THEN start + floor((sec - start) / $%[6]d) * $%[6]d ELSE start END AS burst,
  SUM(targets) AS targets FROM c GROUP BY 1)
SELECT COUNT(*) FILTER (WHERE targets > 0), COALESCE((SELECT targets FROM g ORDER BY burst DESC LIMIT 1), 0) FROM g`,
		sqlEventTime, sqlErrorCode0, codes, target, where, stickyWindow, gap, split)

	var r datastore.BurstsResult

	err := p.queryInt64s(ctx, "count health event bursts", sql, args, &r.Bursts, &r.LatestTargets)

	return r, err
}

// CountSoloGroups reads the groups of the candidates, then runs the look-up of each group: per state key, the
// newest second of the events that satisfy Others, and whether one of them is active.
func (p *PostgreSQLHealthEventStore) CountSoloGroups(
	ctx context.Context, q datastore.HealthEventHistoryQuery, s datastore.SoloQuery,
) (int64, error) {
	if err := q.Validate(); err != nil {
		return 0, err
	}

	if err := s.Validate(q); err != nil {
		return 0, err
	}

	groups, err := p.soloGroups(ctx, q, s.GroupBy)
	if err != nil {
		return 0, err
	}

	var solo int64

	for _, group := range groups {
		lookup := q
		lookup.Condition = s.Others(group)

		where, args := historyWhere(lookup)
		state := sqlKey(s.StateKey, &args)
		activeSQL, activeArgs, _ := s.Active.ToSQL(len(args) + 1)
		active := sqlCondition(activeSQL, activeArgs, &args)
		args = append(args, q.TriggerID)

		sql := fmt.Sprintf(`SELECT COUNT(*) FROM (
  SELECT active, sec, MAX(sec) OVER (PARTITION BY k) AS newest FROM (
    SELECT %s AS sec, %s AS k, %s AS active FROM health_events WHERE %s AND id::text <> $%d) a) b
WHERE sec = newest AND active`, sqlEventTime, state, active, where, len(args))

		var activeEvents int64
		if err := p.queryInt64s(ctx, "run the solo look-up", sql, args, &activeEvents); err != nil {
			return 0, err
		}

		if activeEvents == 0 {
			solo++
		}
	}

	return solo, nil
}

func (p *PostgreSQLHealthEventStore) soloGroups(
	ctx context.Context, q datastore.HealthEventHistoryQuery, groupBy datastore.HistoryKey,
) ([]string, error) {
	where, args := historyWhere(q)

	sql := fmt.Sprintf("SELECT g FROM (SELECT DISTINCT %s AS g FROM health_events WHERE %s) d WHERE g IS NOT NULL",
		sqlKey(groupBy, &args), where)

	return p.queryStrings(ctx, "read the solo groups", sql, args)
}

func (p *PostgreSQLHealthEventStore) queryStrings(ctx context.Context, what, sql string, args []any) ([]string, error) {
	rows, err := p.db.QueryContext(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to %s: %w", what, err)
	}
	defer rows.Close()

	var values []string

	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, fmt.Errorf("failed to %s: %w", what, err)
		}

		values = append(values, v)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to %s: %w", what, err)
	}

	return values, nil
}
