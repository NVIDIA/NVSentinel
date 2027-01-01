# Health Events Analyzer Portable Rules

A portable rule runs on MongoDB and on PostgreSQL. A `stage` rule runs only on MongoDB.

A portable rule has two parts:

- `match` is a CEL expression over the incoming event and the result of the rule's aggregate. The analyzer evaluates it.
- The optional `[rules.history]` table selects stored health events with a CEL filter and runs one aggregate over them. The datastore runs the filter and the aggregate.

```toml
[[rules]]
name = "ExampleRepeatedNICError"
recommended_action = "CONTACT_SUPPORT"
evaluate_rule = true
match = """
event.checkName == 'SysLogsNICDriverError' && event.isHealthy == false && size(event.errorCode) > 0
&& event.errorCode[0] in ['netdev_watchdog', 'mlx5_tx_timeout_detected'] && count >= 3
"""

[rules.history]
window = "1h"
filter = "e.checkName == 'SysLogsNICDriverError' && !e.isHealthy && e.errorCode[0] == event.errorCode[0]"
aggregate = "count"
```

A rule has either `stage` or `match`. A portable rule has no `when`. If a rule mixes the two forms, the analyzer does not start. A portable rule takes `[rules.recovery]` as a `stage` rule does.

## How the Analyzer Evaluates a Portable Rule

For each incoming event, the analyzer does these steps:

1. It evaluates the gate. The gate is the top-level `&&` terms of `match` that read only `event`. If the gate is false, `match` cannot be true, so the analyzer sends no query. `health_event_analyzer_rule_skipped_total` counts these events.
2. It puts the values of the event into the filter.
3. It runs the aggregate on the datastore.
4. It evaluates `match` with the result of the aggregate.

A rule without `[rules.history]` decides on the event alone and sends no query. Its `match` cannot read an aggregate result.

If the gate or `match` fails for an event, the rule does not match. The analyzer logs a warning, and `health_event_analyzer_rule_match_errors_total` counts the failure. For example, `event.errorCode[0]` fails for an event without an error code. Thus, check `size(event.errorCode) > 0` before you read `event.errorCode[0]` in `match`.

The analyzer checks each portable rule when it starts: the CEL syntax, the types, the field names, the filter language and the aggregate parameters. If a rule fails a check, the analyzer does not start, and the error names the rule.

If the configuration has a portable rule, the analyzer also does not start when the configuration has an unknown key. For example, `fliter` in place of `filter` would otherwise leave the rule without a filter.

## History

`[rules.history]` has these fields:

| Field | Description |
|---|---|
| `window` | A duration of at least `1s`, such as `24h`. The window ends at the `generatedTimestamp` of the incoming event. |
| `filter` | Optional. A CEL expression that selects the stored health events. Without a filter, the aggregate reads every candidate. |
| `aggregate` | `count`, `distinct`, `bursts` or `solo`. |

The candidates are the stored health events in the window that satisfy the filter. The analyzer always adds these conditions, and a rule cannot remove them:

- The health event is on the node of the incoming event.
- The health event is not a derived event.
- The processing strategy is `EXECUTE_REMEDIATION` or `STORE_AND_ANALYSE`, or it is not set.

The incoming event is also a candidate.

## Filter Language

In a filter, `e` is a stored health event and `event` is the incoming event. The datastore evaluates each part that reads `e`. Each part that reads `event` is a constant. A filter can read `agent`, `checkName`, `nodeName`, `isFatal`, `isHealthy`, `errorCode[0]` and the entity functions of `event`.

A filter can use these expressions:

- `==`, `!=` and `in`, with `&&`, `||` and `!`.
- List literals of strings, and `all()` over a list literal, such as `['REG1', 'REG2'].all(r, e.register(r) == '0')`.
- The fields `agent`, `checkName`, `isFatal` and `isHealthy`, and `e.status.faultRemediated`.
- `e.errorCode[0]`, `e.errorCode.exists(c, c == '31')` and `e.errorCode.exists(c, c in ['31', '43'])`.
- `sets.intersects(e.entities('GPU_UUID'), event.entities('GPU_UUID'))` and `'GPU-1' in e.entities('GPU_UUID')`.
- `e.entity(T)`, the first value of the entities of type `T`.
- `e.register(R)`, the value of the register entity `R`, such as `REG0`. If the health event holds the register more than once, the last value applies.

`e.errorCode[0]`, `e.entity(T)` and `e.register(R)` are null when the value is missing. In a filter, null equals nothing, not even another null. For example, `e.entity('NVLINK') == event.entity('NVLINK')` is false when either event has no NVLINK entity. To test for a missing value, compare it with `null`, as in `e.entity('NVLINK') == null`.

## Aggregates

| Aggregate | Parameters | Results for `match` |
|---|---|---|
| `count` | None. | `count` |
| `distinct` | `keys` | `distinct` |
| `bursts` | `gap`, `sticky_codes`, `sticky_window`, `split_sticky_runs`, `target` | `bursts`, `latestTargets` |
| `solo` | `group_by`, `others`, `state_key`, `active` | `soloGroups` |

A key is `e.errorCode[0]` or `e.entity(T)`. Each aggregate compares `generatedTimestamp` in whole seconds.

### count

`count` is the number of candidates.

### distinct

`keys` holds one or two keys, such as `["e.entity('GPC')", "e.entity('TPC')"]`. `distinct` is the number of distinct values of the keys. A candidate with a null key value is not counted.

### bursts

`bursts` puts the candidates into bursts, in time order:

- Candidates in the same second are in the same burst.
- A candidate is sticky when its `errorCode[0]` is in `sticky_codes`. A sticky candidate continues the current burst when the latest sticky candidate of an earlier second is at most `sticky_window` before it.
- Otherwise, a gap of more than `gap` after the previous candidate starts a new burst.
- If `split_sticky_runs` is true, a burst that a sticky candidate continued over a gap counts once for each `sticky_window`, from the first second of the burst.

`gap` and `sticky_window` are durations of at least `1s`. `sticky_window` and `split_sticky_runs` need `sticky_codes`. `target` is an optional filter that selects the target candidates. Without it, every candidate is a target.

`bursts` is the number of bursts with at least one target candidate. `latestTargets` is the number of target candidates in the latest burst.

### solo

`solo` groups the candidates by the key `group_by`, and makes no group for a null key. For each group, it reads the health events in the window that satisfy `others`, except the incoming event. In `others`, `group` is the key of the group, as in `group in e.entities('GPU_UUID')`.

Of these health events, `solo` keeps the health events of the newest second for each value of the key `state_key`. A value is active when one of these health events satisfies the filter `active`. A group is solo when no value is active. `soloGroups` is the number of solo groups.
