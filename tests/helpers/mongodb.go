// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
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

// Package helpers provides test utilities for the NVSentinel E2E test suite.
//
// IMPORTANT — MongoDB direct-access helpers:
// The helpers in this file (ExecMongosh, InsertStaleResumeToken, DeleteResumeToken, etc.)
// exec mongosh directly inside the MongoDB pod to manipulate resume tokens. This approach
// is specific to the stale-resume-token recovery test (TestStaleResumeTokenRecovery) and
// should NOT be used as a general pattern for other tests. Normal E2E tests should interact
// with MongoDB indirectly through the application's APIs (e.g., sending health events via
// the simple-health-client, checking node labels/annotations via the Kubernetes API).
// Direct MongoDB manipulation bypasses the application layer and can create state that is
// inconsistent with what the application expects.
package helpers

import (
	"context"
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/e2e-framework/klient"
)

const (
	MongoDBDatabase        = "HealthEventsDatabase"
	MongoDBTokenCollection = "ResumeTokens"
)

type mongoDBFlavor struct {
	LabelSelector string
	ContainerName string
	ServiceName   string
}

var (
	bitnamiFlavor = mongoDBFlavor{
		LabelSelector: "app.kubernetes.io/component=mongodb",
		ContainerName: "mongodb",
		ServiceName:   "mongodb-headless",
	}
	perconaFlavor = mongoDBFlavor{
		LabelSelector: "app.kubernetes.io/component=mongod",
		ContainerName: mongodContainerName,
		ServiceName:   "mongodb-rs0",
	}
)

// GetMongoDBPrimaryPodName returns the name of the writable primary MongoDB pod.
// It auto-detects Bitnami vs Percona by trying both label selectors, then picks
// the pod whose ordinal matches the configured primary (ordinal 0 for Bitnami,
// highest-priority member for Percona based on replsetOverrides).
// In a fresh 3-node replica set, ordinal 0 is the primary in both flavors.
func GetMongoDBPrimaryPodName(
	ctx context.Context, t *testing.T, client klient.Client,
) string {
	t.Helper()

	podName, found := TryGetMongoDBPrimaryPodName(ctx, t, client)
	require.True(t, found, "no running MongoDB pod found in namespace %s", NVSentinelNamespace)

	return podName
}

// TryGetMongoDBPrimaryPodName returns the writable primary MongoDB pod if this
// test environment is backed by MongoDB. PostgreSQL-backed e2e jobs do not
// deploy MongoDB, so callers that support both datastores can use the boolean
// return value to skip MongoDB-specific assertions.
func TryGetMongoDBPrimaryPodName(
	ctx context.Context, t *testing.T, client klient.Client,
) (string, bool) {
	t.Helper()

	for _, flavor := range []mongoDBFlavor{perconaFlavor, bitnamiFlavor} {
		pods := &v1.PodList{}
		err := client.Resources().List(ctx, pods, func(opts *metav1.ListOptions) {
			opts.LabelSelector = flavor.LabelSelector
		})
		require.NoError(t, err, "failed to list MongoDB pods with selector %s", flavor.LabelSelector)

		var runningPods []v1.Pod

		for _, pod := range pods.Items {
			if pod.Namespace == NVSentinelNamespace && pod.Status.Phase == v1.PodRunning {
				runningPods = append(runningPods, pod)
			}
		}

		if len(runningPods) == 0 {
			continue
		}

		// Prefer ordinal-0 pod (the configured primary in both Bitnami and
		// Percona deployments with replsetOverrides giving it highest priority).
		for _, pod := range runningPods {
			if strings.HasSuffix(pod.Name, "-0") {
				t.Logf("Found primary MongoDB pod: %s (flavor: %s)", pod.Name, flavor.ContainerName)
				return pod.Name, true
			}
		}

		// Fallback: return any running pod (shouldn't happen with 3-node RS).
		t.Logf("Found running MongoDB pod (no -0 ordinal): %s (flavor: %s)", runningPods[0].Name, flavor.ContainerName)

		return runningPods[0].Name, true
	}

	t.Logf("No running MongoDB pod found in namespace %s", NVSentinelNamespace)

	return "", false
}

// detectMongoDBFlavor determines whether the given pod belongs to a Bitnami or
// Percona deployment by checking its labels. Returns the matching flavor.
func detectMongoDBFlavor(ctx context.Context, t *testing.T, client klient.Client, podName string) mongoDBFlavor {
	t.Helper()

	pods := &v1.PodList{}
	err := client.Resources().List(ctx, pods, func(opts *metav1.ListOptions) {
		opts.LabelSelector = perconaFlavor.LabelSelector
	})
	require.NoError(t, err, "failed to list Percona pods")

	for _, pod := range pods.Items {
		if pod.Name == podName && pod.Namespace == NVSentinelNamespace {
			t.Logf("Detected Percona MongoDB flavor for pod %s", podName)
			return perconaFlavor
		}
	}

	t.Logf("Detected Bitnami MongoDB flavor for pod %s", podName)

	return bitnamiFlavor
}

// readPerconaCredentials reads the databaseAdmin username and password from the
// Percona operator's internal-mongodb-users Secret. These are not injected as
// env vars into the mongod container, so we must fetch them via the K8s API.
func readPerconaCredentials(ctx context.Context, t *testing.T, restConfig *rest.Config) (string, string) {
	t.Helper()

	clientset, err := kubernetes.NewForConfig(restConfig)
	require.NoError(t, err, "failed to create kubernetes clientset")

	secret, err := clientset.CoreV1().Secrets(NVSentinelNamespace).Get(ctx, "internal-mongodb-users", metav1.GetOptions{})
	require.NoError(t, err, "failed to read internal-mongodb-users secret")

	user := string(secret.Data["MONGODB_DATABASE_ADMIN_USER"])
	pass := string(secret.Data["MONGODB_DATABASE_ADMIN_PASSWORD"])

	require.NotEmpty(t, user, "MONGODB_DATABASE_ADMIN_USER not found in secret")
	require.NotEmpty(t, pass, "MONGODB_DATABASE_ADMIN_PASSWORD not found in secret")

	return user, pass
}

// buildMongoshCommand constructs a mongosh command against the headless service
// hostname. TLS and auth flags are auto-detected at exec time inside the pod:
//   - Bitnami: TLS via /certs/mongodb.pem, auth via MONGODB_ROOT_PASSWORD (user: root)
//   - Percona: mTLS via /etc/mongodb-ssl-internal/ certs (operator-managed), auth
//     via credentials read from the internal-mongodb-users Secret
//
// IMPORTANT: All JavaScript passed to jsEval MUST use double quotes for strings
// (not single quotes), because the --eval argument is wrapped in single quotes
// to prevent shell expansion of $ characters (e.g. $set, $external).
func buildMongoshCommand(mongoPod string, flavor mongoDBFlavor, perconaUser, perconaPass, jsEval string) []string {
	host := fmt.Sprintf("%s.%s.%s.svc.cluster.local", mongoPod, flavor.ServiceName, NVSentinelNamespace)

	if flavor.ContainerName == mongodContainerName {
		return buildPerconaMongoshCommand(host, perconaUser, perconaPass, jsEval)
	}

	return buildBitnamiMongoshCommand(host, jsEval)
}

// buildPerconaMongoshCommand constructs a shell command for Percona mongod pods.
// Credentials are base64-encoded to safely pass through shell without metacharacter
// issues (passwords may contain $, spaces, backticks, etc.). Variables are always
// expanded inside double quotes to prevent word-splitting.
//
// TLS: Percona requires mTLS (client must present a certificate). The operator
// mounts internal certs at /etc/mongodb-ssl-internal/. We combine tls.crt and
// tls.key into a PEM file for mongosh. If the cert dir is absent (TLS disabled),
// we fall back to a plain connection.
func buildPerconaMongoshCommand(host, user, pass, jsEval string) []string {
	userB64 := base64.StdEncoding.EncodeToString([]byte(user))
	passB64 := base64.StdEncoding.EncodeToString([]byte(pass))

	//nolint:lll // shell one-liner is clearer without artificial line breaks
	script := fmt.Sprintf(
		`PERCONA_USER="$(printf '%%s' '%s' | base64 -d)"; `+
			`PERCONA_PASS="$(printf '%%s' '%s' | base64 -d)"; `+
			`TLS_ARGS=""; `+
			`if [ -f /etc/mongodb-ssl-internal/tls.crt ]; then `+
			`cat /etc/mongodb-ssl-internal/tls.crt /etc/mongodb-ssl-internal/tls.key > /tmp/mongod-test.pem; `+
			`TLS_ARGS="--tls --tlsCAFile /etc/mongodb-ssl-internal/ca.crt --tlsCertificateKeyFile /tmp/mongod-test.pem"; fi; `+
			`mongosh --quiet --host %s $TLS_ARGS `+
			`--username "$PERCONA_USER" --password "$PERCONA_PASS" `+
			`--authenticationDatabase admin --authenticationMechanism SCRAM-SHA-256 `+
			`--eval '%s'`,
		userB64, passB64, host, jsEval,
	)

	return []string{shellBinary, "-c", script}
}

// buildBitnamiMongoshCommand constructs a shell command for Bitnami mongodb pods.
// TLS and auth flags are auto-detected from env vars and cert files inside the pod.
// Auth credentials are passed via properly quoted variable references to prevent
// word-splitting on passwords containing spaces or shell metacharacters.
func buildBitnamiMongoshCommand(host, jsEval string) []string {
	//nolint:lll // shell one-liner is clearer without artificial line breaks
	script := fmt.Sprintf(
		`TLS_ARGS=""; `+
			`if [ -f /certs/mongodb.pem ]; then `+
			`TLS_ARGS="--tls --tlsCAFile /certs/mongodb-ca-cert `+
			`--tlsCertificateKeyFile /certs/mongodb.pem"; fi; `+
			`AUTH=""; `+
			`if [ -n "$MONGODB_ROOT_PASSWORD" ]; then AUTH=1; fi; `+
			`mongosh --quiet `+
			`--host %s `+
			`$TLS_ARGS `+
			`${AUTH:+--username root --password "$MONGODB_ROOT_PASSWORD" `+
			`--authenticationDatabase admin `+
			`--authenticationMechanism SCRAM-SHA-256} `+
			`--eval '%s'`,
		host, jsEval,
	)

	return []string{shellBinary, "-c", script}
}

// ExecMongosh runs a JavaScript expression inside a MongoDB pod via mongosh.
// Returns stdout and stderr from the command execution.
// All JS strings in the eval expression MUST use double quotes (not single quotes).
func ExecMongosh(
	ctx context.Context, t *testing.T, restConfig *rest.Config, client klient.Client, mongoPod, js string,
) (string, string) {
	t.Helper()

	flavor := detectMongoDBFlavor(ctx, t, client, mongoPod)

	var perconaUser, perconaPass string
	if flavor.ContainerName == mongodContainerName {
		perconaUser, perconaPass = readPerconaCredentials(ctx, t, restConfig)
	}

	cmd := buildMongoshCommand(mongoPod, flavor, perconaUser, perconaPass, js)
	stdout, stderr, err := ExecInPod(ctx, restConfig, NVSentinelNamespace, mongoPod, flavor.ContainerName, cmd)
	require.NoError(t, err, "mongosh exec failed: stdout=%s stderr=%s", stdout, stderr)

	return stdout, stderr
}

// StaleTokenMarker is the _data value inserted by InsertStaleResumeToken.
// It is not valid hex, causing MongoDB to return FailedToParse (error code 9) on the
// Watch() call. Tests check for this string to verify the recovery path deleted the token.
const StaleTokenMarker = "INVALID_STALE_TOKEN"

// InsertStaleResumeToken inserts an invalid resume token for the given clientName into
// the ResumeTokens collection. The token's _data is not valid hex, causing MongoDB to
// return FailedToParse (error code 9) on the Watch() call. This works regardless of
// oplog state.
func InsertStaleResumeToken(
	ctx context.Context, t *testing.T, restConfig *rest.Config, client klient.Client, mongoPod, clientName string,
) {
	t.Helper()
	t.Logf("Inserting stale resume token for client %q into MongoDB", clientName)

	js := fmt.Sprintf(`
		db = db.getSiblingDB("%s");
		db.%s.updateOne(
			{ clientName: "%s" },
			{ $set: { clientName: "%s", resumeToken: { _data: "%s" } } },
			{ upsert: true }
		);
		let saved = db.%s.findOne({ clientName: "%s" });
		printjson(saved);
		print("Stale resume token inserted for %s");
	`, MongoDBDatabase,
		MongoDBTokenCollection, clientName, clientName, StaleTokenMarker,
		MongoDBTokenCollection, clientName, clientName)

	stdout, _ := ExecMongosh(ctx, t, restConfig, client, mongoPod, js)
	t.Logf("InsertStaleResumeToken output: %s", strings.TrimSpace(stdout))
}

// DeleteResumeToken removes the resume token for the given clientName from MongoDB.
func DeleteResumeToken(
	ctx context.Context, t *testing.T, restConfig *rest.Config, client klient.Client, mongoPod, clientName string,
) {
	t.Helper()
	t.Logf("Deleting resume token for client %q from MongoDB", clientName)

	js := fmt.Sprintf(`
		db = db.getSiblingDB("%s");
		result = db.%s.deleteOne({ clientName: "%s" });
		print("Deleted " + result.deletedCount + " resume token(s) for %s");
	`, MongoDBDatabase, MongoDBTokenCollection, clientName, clientName)

	stdout, _ := ExecMongosh(ctx, t, restConfig, client, mongoPod, js)
	t.Logf("DeleteResumeToken output: %s", strings.TrimSpace(stdout))
}

// GetResumeTokenDoc returns the resume token document for the given clientName, or empty string if not found.
func GetResumeTokenDoc(
	ctx context.Context, t *testing.T, restConfig *rest.Config, client klient.Client, mongoPod, clientName string,
) string {
	t.Helper()

	js := fmt.Sprintf(`
		db = db.getSiblingDB("%s");
		doc = db.%s.findOne({ clientName: "%s" });
		if (doc) { printjson(doc); } else { print("NOT_FOUND"); }
	`, MongoDBDatabase, MongoDBTokenCollection, clientName)

	stdout, _ := ExecMongosh(ctx, t, restConfig, client, mongoPod, js)

	return strings.TrimSpace(stdout)
}

// CancelledHealthEventFaultRemediated returns true when the matching cancelled
// HealthEvent document has the faultRemediated completion marker set to true.
func CancelledHealthEventFaultRemediated(
	ctx context.Context,
	t *testing.T,
	restConfig *rest.Config,
	client klient.Client,
	mongoPod, nodeName, message string,
) bool {
	t.Helper()

	js := fmt.Sprintf(`
		db = db.getSiblingDB("%s");
		const doc = db.HealthEvents.findOne({
			"healthevent.nodename": %q,
			"healthevent.message": %q,
			"healtheventstatus.nodequarantined": "Cancelled"
		});
		if (doc && doc.healtheventstatus &&
			doc.healtheventstatus.faultremediated &&
			doc.healtheventstatus.faultremediated.value === true) {
			print("FAULT_REMEDIATED_TRUE");
		} else {
			print("NOT_READY");
			if (doc) {
				printjson(doc.healtheventstatus);
			}
		}
	`, MongoDBDatabase, nodeName, message)

	stdout, _ := ExecMongosh(ctx, t, restConfig, client, mongoPod, js)

	return strings.Contains(stdout, "FAULT_REMEDIATED_TRUE")
}

// HealthEventDrainMethod reads drainDecision.method for the newest succeeded health event that
// matches. Test nodes are reused, so an older event can carry the same message.
// ok is false until that document is visible with a method. In Kubernetes mode, it reads the
// drain method of the session from the NodeHealth object of the node.
func HealthEventDrainMethod(
	ctx context.Context, t *testing.T, restConfig *rest.Config, client klient.Client, nodeName, message string,
) (string, bool) {
	t.Helper()

	if KubernetesModeDeployed(t, client) {
		return nodeHealthDrainMethod(ctx, t, client, nodeName)
	}

	decision, ok := healthEventDrainDecision(ctx, t, restConfig, client, nodeName, message, "Succeeded")
	if !ok || decision.method == "" {
		return "", false
	}

	return decision.method, true
}

// HealthEventDrainScope reads the drain scope of the newest AlreadyDrained event that matches.
// entityType and entityValue are empty when that event recorded a drain of the full node.
// ok is false until the document is visible. method is empty when the event recorded no method.
func HealthEventDrainScope(
	ctx context.Context, t *testing.T, restConfig *rest.Config, client klient.Client, nodeName, message string,
) (entityType, entityValue, method string, ok bool) {
	t.Helper()

	decision, ok := healthEventDrainDecision(ctx, t, restConfig, client, nodeName, message, "AlreadyDrained")

	return decision.entityType, decision.entityValue, decision.method, ok
}

// HealthEventDrainStopped reports whether the event has Stopped status and a saved stop decision
// from ruleSet. A stop decision has no method.
func HealthEventDrainStopped(
	ctx context.Context, t *testing.T, restConfig *rest.Config, client klient.Client,
	nodeName, message, ruleSet string,
) bool {
	t.Helper()

	decision, ok := healthEventDrainDecision(ctx, t, restConfig, client, nodeName, message, "Stopped")

	return ok && decision.stopped && decision.ruleSet == ruleSet && decision.method == ""
}

// storedDrainDecision is the drain decision saved in a health event document.
type storedDrainDecision struct {
	entityType, entityValue, method, ruleSet string
	stopped                                  bool
}

// healthEventDrainDecision reads the drain decision of the newest event that matches the node, the
// message, and the pod eviction status. The event document is stored only in the datastore, so the
// check reads MongoDB or PostgreSQL. ok is false until a matching document with a decision is visible.
func healthEventDrainDecision(
	ctx context.Context, t *testing.T, restConfig *rest.Config, client klient.Client,
	nodeName, message, evictionStatus string,
) (storedDrainDecision, bool) {
	t.Helper()

	if podName, found := TryGetMongoDBPrimaryPodName(ctx, t, client); found {
		return mongoDrainDecision(ctx, t, restConfig, client, podName, nodeName, message, evictionStatus)
	}

	if podName, found := postgresPrimaryPodName(ctx, t, client); found {
		return postgresDrainDecision(ctx, t, restConfig, podName, nodeName, message, evictionStatus)
	}

	t.Logf("No MongoDB or PostgreSQL pod found for drain decision lookup")

	return storedDrainDecision{}, false
}

// mongoDrainDecision reads the drain decision of the newest matching event from MongoDB.
func mongoDrainDecision(
	ctx context.Context, t *testing.T, restConfig *rest.Config, client klient.Client,
	mongoPod, nodeName, message, evictionStatus string,
) (storedDrainDecision, bool) {
	t.Helper()

	js := fmt.Sprintf(`
		db = db.getSiblingDB("%s");
		const doc = db.HealthEvents.find({
			"healthevent.nodename": %q,
			"healthevent.message": %q,
			"healtheventstatus.userpodsevictionstatus.status": %q
		}).sort({ createdAt: -1 }).limit(1).toArray()[0];
		if (!doc || !doc.healtheventstatus || !doc.healtheventstatus.draindecision) {
			print("NOT_READY");
		} else {
			const decision = doc.healtheventstatus.draindecision;
			const scope = decision.scope || {};
			print((scope.entitytype || "") + "\t" + (scope.entityvalue || "") + "\t" + (decision.method || "") +
				"\t" + (decision.ruleset || "") + "\t" + (decision.stopped === true ? "true" : "false"));
		}
	`, MongoDBDatabase, nodeName, message, evictionStatus)

	stdout, _ := ExecMongosh(ctx, t, restConfig, client, mongoPod, js)

	return parseDrainDecision(stdout)
}

// postgresDrainDecision reads the drain decision of the newest matching event from PostgreSQL.
func postgresDrainDecision(
	ctx context.Context, t *testing.T, restConfig *rest.Config, podName, nodeName, message, evictionStatus string,
) (storedDrainDecision, bool) {
	t.Helper()

	query := fmt.Sprintf(`
		SELECT CASE
			WHEN document #> '{healtheventstatus,draindecision}' IS NULL THEN 'NOT_READY'
			ELSE COALESCE(document #>> '{healtheventstatus,draindecision,scope,entitytype}', '')
				|| E'\t' || COALESCE(document #>> '{healtheventstatus,draindecision,scope,entityvalue}', '')
				|| E'\t' || COALESCE(document #>> '{healtheventstatus,draindecision,method}', '')
				|| E'\t' || COALESCE(document #>> '{healtheventstatus,draindecision,ruleset}', '')
				|| E'\t' || COALESCE(document #>> '{healtheventstatus,draindecision,stopped}', 'false')
			END
		FROM health_events
		WHERE node_name = '%s'
		  AND document #>> '{healthevent,message}' = '%s'
		  AND document #>> '{healtheventstatus,userpodsevictionstatus,status}' = '%s'
		ORDER BY created_at DESC
		LIMIT 1;
	`, sqlLiteral(nodeName), sqlLiteral(message), sqlLiteral(evictionStatus))

	stdout, stderr, err := queryPostgres(ctx, restConfig, podName, query)
	if err != nil {
		t.Logf("PostgreSQL drain decision lookup failed: %v stderr=%s", err, stderr)

		return storedDrainDecision{}, false
	}

	return parseDrainDecision(stdout)
}

// parseDrainDecision splits the entity type, entity value, method, rule set, and stopped flag returned
// by a decision lookup.
func parseDrainDecision(stdout string) (storedDrainDecision, bool) {
	// Keep tabs. A full-node decision with no method starts with empty fields separated by tabs,
	// and TrimSpace would delete them.
	text := strings.Trim(stdout, "\r\n ")
	if text == "" || strings.Contains(text, "NOT_READY") {
		return storedDrainDecision{}, false
	}

	parts := strings.Split(text, "\t")
	if len(parts) != 5 {
		return storedDrainDecision{}, false
	}

	stopped, err := strconv.ParseBool(parts[4])
	if err != nil {
		return storedDrainDecision{}, false
	}

	return storedDrainDecision{
		entityType:  parts[0],
		entityValue: parts[1],
		method:      parts[2],
		ruleSet:     parts[3],
		stopped:     stopped,
	}, true
}

// HealthEventQuarantineStatus reads healtheventstatus.nodequarantined of the node's newest health
// event with the given message, from MongoDB or PostgreSQL. ok is false until it has a status.
func HealthEventQuarantineStatus(
	ctx context.Context, t *testing.T, restConfig *rest.Config, client klient.Client, nodeName, message string,
) (string, bool) {
	t.Helper()

	if podName, found := TryGetMongoDBPrimaryPodName(ctx, t, client); found {
		js := fmt.Sprintf(`
			db = db.getSiblingDB("%s");
			const doc = db.HealthEvents.find({
				"healthevent.nodename": %q,
				"healthevent.message": %q
			}).sort({ createdAt: -1 }).limit(1).toArray()[0];
			if (doc && doc.healtheventstatus && doc.healtheventstatus.nodequarantined) {
				print("NODE_QUARANTINED=" + doc.healtheventstatus.nodequarantined);
			} else {
				print("NOT_READY");
			}
		`, MongoDBDatabase, nodeName, message)

		stdout, _ := ExecMongosh(ctx, t, restConfig, client, podName, js)

		for _, line := range strings.Split(stdout, "\n") {
			if status, found := strings.CutPrefix(strings.TrimSpace(line), "NODE_QUARANTINED="); found {
				return status, true
			}
		}

		return "", false
	}

	podName, found := postgresPrimaryPodName(ctx, t, client)
	if !found {
		t.Logf("No MongoDB or PostgreSQL pod found for quarantine status lookup")

		return "", false
	}

	query := fmt.Sprintf(`
		SELECT COALESCE(document #>> '{healtheventstatus,nodequarantined}', '')
		FROM health_events
		WHERE node_name = '%s'
		  AND document #>> '{healthevent,message}' = '%s'
		ORDER BY created_at DESC
		LIMIT 1;
	`, sqlLiteral(nodeName), sqlLiteral(message))

	stdout, stderr, err := queryPostgres(ctx, restConfig, podName, query)
	if err != nil {
		t.Logf("PostgreSQL quarantine status lookup failed: %v stderr=%s", err, stderr)

		return "", false
	}

	status := strings.TrimSpace(stdout)

	return status, status != ""
}

// HealthEventStored reports whether a health event for the node with the message of the event is in
// MongoDB or PostgreSQL. The node-local platform connector replies before it stores an event,
// so a test that needs the event in the datastore must wait for this. In Kubernetes mode, it
// reports whether the NodeHealth object of the node has the fault of the event.
func HealthEventStored(
	ctx context.Context, t *testing.T, restConfig *rest.Config, client klient.Client, event *HealthEventTemplate,
) bool {
	t.Helper()

	if KubernetesModeDeployed(t, client) {
		return nodeHealthStored(ctx, t, client, event)
	}

	nodeName, message := event.NodeName, event.Message

	if podName, found := TryGetMongoDBPrimaryPodName(ctx, t, client); found {
		js := fmt.Sprintf(`
			db = db.getSiblingDB("%s");
			const count = db.HealthEvents.countDocuments({
				"healthevent.nodename": %q,
				"healthevent.message": %q
			});
			print("STORED_COUNT=" + count);
		`, MongoDBDatabase, nodeName, message)

		stdout, _ := ExecMongosh(ctx, t, restConfig, client, podName, js)

		for _, line := range strings.Split(stdout, "\n") {
			if count, found := strings.CutPrefix(strings.TrimSpace(line), "STORED_COUNT="); found {
				return count != "0"
			}
		}

		return false
	}

	podName, found := postgresPrimaryPodName(ctx, t, client)
	if !found {
		t.Logf("No MongoDB or PostgreSQL pod found for stored event lookup")

		return false
	}

	query := fmt.Sprintf(`
		SELECT COUNT(*)
		FROM health_events
		WHERE node_name = '%s'
		  AND document #>> '{healthevent,message}' = '%s';
	`, sqlLiteral(nodeName), sqlLiteral(message))

	stdout, stderr, err := queryPostgres(ctx, restConfig, podName, query)
	if err != nil {
		t.Logf("PostgreSQL stored event lookup failed: %v stderr=%s", err, stderr)

		return false
	}

	count := strings.TrimSpace(stdout)

	return count != "" && count != "0"
}

// postgresPrimaryPodName returns the running PostgreSQL primary pod in the NVSentinel namespace.
// found is false when the cluster uses MongoDB instead.
func postgresPrimaryPodName(ctx context.Context, t *testing.T, client klient.Client) (string, bool) {
	t.Helper()

	pods := &v1.PodList{}
	err := client.Resources().List(ctx, pods, func(opts *metav1.ListOptions) {
		opts.LabelSelector = "app.kubernetes.io/name=postgresql,app.kubernetes.io/component=primary"
	})
	require.NoError(t, err, "failed to list PostgreSQL pods")

	for _, pod := range pods.Items {
		if pod.Namespace == NVSentinelNamespace && pod.Status.Phase == v1.PodRunning {
			return pod.Name, true
		}
	}

	return "", false
}

// queryPostgres runs one query in the PostgreSQL primary pod and returns the unaligned tuples.
func queryPostgres(ctx context.Context, restConfig *rest.Config, podName, query string) (string, string, error) {
	return ExecInPod(ctx, restConfig, NVSentinelNamespace, podName, "postgresql",
		[]string{"psql", "-U", "postgres", "-d", "nvsentinel", "-tAc", query})
}

// sqlLiteral escapes single quotes so the value can sit inside a quoted SQL string.
func sqlLiteral(value string) string {
	return strings.ReplaceAll(value, "'", "''")
}

// HealthEventRemediationStopped reports whether the newest event of the node with the message has a
// recorded stop from ruleSet and is closed as not remediated. The event document is stored only in
// the datastore, so the check reads MongoDB or PostgreSQL.
func HealthEventRemediationStopped(
	ctx context.Context, t *testing.T, restConfig *rest.Config, client klient.Client,
	nodeName, message, ruleSet string,
) bool {
	t.Helper()

	d, ok := healthEventRemediationDecision(ctx, t, restConfig, client, nodeName, message)

	return ok && d.closed && d.ruleSet == ruleSet && d.stopped && !d.remediated
}

// HealthEventRemediationSelected reports whether the newest event of the node with the message has a recorded
// decision in which ruleSet selected action, and is closed as remediated.
func HealthEventRemediationSelected(
	ctx context.Context, t *testing.T, restConfig *rest.Config, client klient.Client,
	nodeName, message, ruleSet, action string,
) bool {
	t.Helper()

	d, ok := healthEventRemediationDecision(ctx, t, restConfig, client, nodeName, message)

	return ok && d.closed && d.ruleSet == ruleSet && d.action == action && !d.stopped && d.remediated
}

// remediationDecision is the recorded remediation decision of an event, with its faultremediated value. closed is
// false while faultremediated is not a boolean, which it is not until fault-remediation closes the event.
type remediationDecision struct {
	ruleSet    string
	action     string
	stopped    bool
	closed     bool
	remediated bool
}

// healthEventRemediationDecision reads the remediation decision of the newest event of the node with the message. The
// event document is stored only in the datastore, so it reads MongoDB or PostgreSQL. ok is false until the decision
// is recorded.
func healthEventRemediationDecision(
	ctx context.Context, t *testing.T, restConfig *rest.Config, client klient.Client, nodeName, message string,
) (remediationDecision, bool) {
	t.Helper()

	var (
		stdout string
		found  bool
	)

	if podName, ok := TryGetMongoDBPrimaryPodName(ctx, t, client); ok {
		stdout, found = mongoRemediationStop(ctx, t, restConfig, client, podName, nodeName, message), true
	} else if podName, ok := postgresPrimaryPodName(ctx, t, client); ok {
		stdout, found = postgresRemediationStop(ctx, t, restConfig, podName, nodeName, message), true
	}

	if !found {
		t.Logf("No MongoDB or PostgreSQL pod found for remediation decision lookup")

		return remediationDecision{}, false
	}

	return parseRemediationDecision(stdout)
}

// parseRemediationDecision reads the REMEDIATION_STOP line that mongoRemediationStop and
// postgresRemediationStop print: the rule set, the stopped flag, faultremediated, and the action.
// The action of a stop is empty, so the line keeps its trailing tab.
func parseRemediationDecision(stdout string) (remediationDecision, bool) {
	for _, line := range strings.Split(stdout, "\n") {
		fields, ok := strings.CutPrefix(strings.Trim(line, " \r"), "REMEDIATION_STOP\t")
		if !ok {
			continue
		}

		parts := strings.Split(fields, "\t")
		if len(parts) != 4 {
			return remediationDecision{}, false
		}

		stopped, err := strconv.ParseBool(parts[1])
		if err != nil {
			return remediationDecision{}, false
		}

		remediated, err := strconv.ParseBool(parts[2])

		return remediationDecision{
			ruleSet: parts[0], action: parts[3], stopped: stopped, closed: err == nil, remediated: remediated,
		}, true
	}

	return remediationDecision{}, false
}

// mongoRemediationStop prints the rule set, the stopped flag, faultremediated, and the action of the
// newest matching event. MongoDB stores faultremediated as {value: bool}.
func mongoRemediationStop(
	ctx context.Context, t *testing.T, restConfig *rest.Config, client klient.Client,
	mongoPod, nodeName, message string,
) string {
	t.Helper()

	js := fmt.Sprintf(`
		db = db.getSiblingDB("%s");
		const doc = db.HealthEvents.find({
			"healthevent.nodename": %q,
			"healthevent.message": %q
		}).sort({ createdAt: -1 }).limit(1).toArray()[0];
		const status = doc && doc.healtheventstatus;
		const decision = status && status.remediationdecision;
		if (!decision) {
			print("NOT_READY");
		} else {
			const fr = status.faultremediated;
			const remediated = (fr !== null && typeof fr === "object") ? fr.value : fr;
			print("REMEDIATION_STOP\t" + (decision.ruleset || "") + "\t" +
				(decision.stopped === true ? "true" : "false") + "\t" + String(remediated) + "\t" +
				(decision.action || ""));
		}
	`, MongoDBDatabase, nodeName, message)

	stdout, _ := ExecMongosh(ctx, t, restConfig, client, mongoPod, js)

	return stdout
}

// postgresRemediationStop prints the same fields as mongoRemediationStop from PostgreSQL.
func postgresRemediationStop(
	ctx context.Context, t *testing.T, restConfig *rest.Config, podName, nodeName, message string,
) string {
	t.Helper()

	query := fmt.Sprintf(`
		SELECT CASE
			WHEN document #> '{healtheventstatus,remediationdecision}' IS NULL THEN 'NOT_READY'
			ELSE 'REMEDIATION_STOP'
				|| E'\t' || COALESCE(document #>> '{healtheventstatus,remediationdecision,ruleset}', '')
				|| E'\t' || COALESCE(document #>> '{healtheventstatus,remediationdecision,stopped}', 'false')
				|| E'\t' || COALESCE(document #>> '{healtheventstatus,faultremediated,value}',
					document #>> '{healtheventstatus,faultremediated}', 'undefined')
				|| E'\t' || COALESCE(document #>> '{healtheventstatus,remediationdecision,action}', '')
			END
		FROM health_events
		WHERE node_name = '%s'
		  AND document #>> '{healthevent,message}' = '%s'
		ORDER BY created_at DESC
		LIMIT 1;
	`, sqlLiteral(nodeName), sqlLiteral(message))

	stdout, stderr, err := queryPostgres(ctx, restConfig, podName, query)
	if err != nil {
		t.Logf("PostgreSQL remediation decision lookup failed: %v stderr=%s", err, stderr)

		return ""
	}

	return stdout
}

// LatestHealthEventRemediationAction returns the action of the remediation decision recorded
// on the latest HealthEvent for the node with the message, or "" when none is recorded yet.
func LatestHealthEventRemediationAction(
	ctx context.Context,
	t *testing.T,
	restConfig *rest.Config,
	client klient.Client,
	mongoPod, nodeName, message string,
) string {
	t.Helper()

	js := fmt.Sprintf(`
		db = db.getSiblingDB("%s");
		const docs = db.HealthEvents.find({
			"healthevent.nodename": %q,
			"healthevent.message": %q
		}).sort({ createdAt: -1 }).limit(1).toArray();
		const decision = docs.length > 0 && docs[0].healtheventstatus &&
			docs[0].healtheventstatus.remediationdecision;
		if (decision && decision.action) {
			print("REMEDIATION_ACTION=" + decision.action);
		} else {
			print("NOT_READY");
		}
	`, MongoDBDatabase, nodeName, message)

	stdout, _ := ExecMongosh(ctx, t, restConfig, client, mongoPod, js)

	for _, line := range strings.Split(stdout, "\n") {
		if action, found := strings.CutPrefix(strings.TrimSpace(line), "REMEDIATION_ACTION="); found {
			return action
		}
	}

	return ""
}
