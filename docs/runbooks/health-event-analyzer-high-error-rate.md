# Runbook: Health Event Analyzer High Error Rate

## Symptoms

**Prometheus Alert:** `HealthEventAnalyzerHighErrorRate`

**Metric:** High ratio of `health_event_analyzer_event_processing_errors` to `health_event_analyzer_events_received_total`

**Common Causes:**

1. Malformed MongoDB aggregation queries in the `stage` rules of the Health Events Analyzer configuration (MongoDB only)
2. Datastore connection errors (network issues, service unavailable, authentication failures)

## Overview

The Health Events Analyzer (HEA) processes health events from the datastore, MongoDB or PostgreSQL. It applies the rules that the `health-events-analyzer-config` ConfigMap defines. A `stage` rule contains MongoDB aggregation pipeline queries, and runs only on MongoDB. A portable rule that does not compile stops the analyzer at startup, so it does not cause this alert. Errors can occur because of:

- Syntax errors in the aggregation pipeline queries
- Typos in field names (for example, `generatedtimestap` instead of `generatedtimestamp`)
- Invalid MongoDB operators (for example, `$notequal` instead of `$ne`)
- Datastore connectivity issues

## Diagnosis Steps

### Issue 1: Malformed Database Queries in Configuration

The Health Events Analyzer runs the rules that the configuration file defines. These rules contain queries in MongoDB aggregation pipeline syntax. A typo or a syntax error causes a processing failure each time the analyzer evaluates the rule to process an event.

**Diagnosis:**

```bash
# Check for query syntax errors in logs
kubectl logs -n nvsentinel deployment/health-events-analyzer --tail=200 | \
  grep -E "Failed to execute aggregation pipeline|Failed to parse stage"

# Common error patterns to look for:
# - "Unrecognized pipeline stage name" → Invalid MongoDB operator (e.g., $notequal)
# - "field not found" → Typo in field name (e.g., generatedtimestap)
# - "parse error" → JSON syntax error in the query
```

**Solution:**

```bash
# 1. Edit the configuration to fix the query syntax
kubectl -n nvsentinel edit configmap health-events-analyzer-config

# 2. Restart the deployment to pick up the new configuration
kubectl -n nvsentinel rollout restart deployment/health-events-analyzer

# 3. Wait for the new pod to be ready
kubectl -n nvsentinel rollout status deployment/health-events-analyzer

# 4. Verify the fix by monitoring logs for errors
kubectl -n nvsentinel logs deployment/health-events-analyzer -f | \
  grep -E "Failed to execute|Failed to parse stage"

# If no errors appear, the fix was successful
```

### Issue 2: Datastore Connection Error

The Health Events Analyzer connects to the datastore to listen for inserted health events and to run the rule queries. It publishes new health events to platform-connectors over gRPC, the same as any other health monitor. Connection errors stop event processing. They also increase the `health_event_analyzer_event_processing_errors` metric: for the `execute_pipeline_error` error type when a `stage` rule fails, and for the `rule_query_error` error type when the history query of a portable rule fails.

To diagnose and correct MongoDB connection issues, follow the [MongoDB Connection Error runbook](mongodb-connection-error.md).

To examine the PostgreSQL connection, see [PostgreSQL Provider](../postgresql-provider.md).

If the MongoDB pods are healthy, examine the Health Events Analyzer pod for connectivity errors:

```bash
# Check for connection errors in HEA logs
kubectl -n nvsentinel logs deployment/health-events-analyzer --tail=100 | \
  grep -iE "connection refused|connection timeout|dial tcp.*mongodb|failed to connect to mongodb|mongo.*error"

# If you see errors like:
# - "connection refused" → MongoDB service is not available
# - "connection timeout" → Network issues or MongoDB not responding
# - "authentication failed" → MongoDB credentials issue
# - "no such host" → MongoDB service DNS resolution failing

# re-establish the connection by restarting the pod
kubectl -n nvsentinel rollout restart deployment/health-events-analyzer

# verify the connection is established
kubectl -n nvsentinel logs deployment/health-events-analyzer -f | \
  grep -iE "connection|mongodb|connected|ready"

# Look for messages like:
# - "Successfully pinged database to confirm connectivity" → Success
# - Continuing to see connection errors → Investigate further (check service, network policies, credentials)
```