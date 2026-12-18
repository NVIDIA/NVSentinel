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

package factory

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/XSAM/otelsql"
	_ "github.com/lib/pq" // PostgreSQL driver
	semconv "go.opentelemetry.io/otel/semconv/v1.24.0"
	"k8s.io/apimachinery/pkg/util/wait"

	"github.com/nvidia/nvsentinel/commons/pkg/tracing"
	"github.com/nvidia/nvsentinel/store-client/pkg/client"
	"github.com/nvidia/nvsentinel/store-client/pkg/config"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	providers_postgresql "github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers/postgresql"
)

// ClientFactory provides a simple interface for creating database clients
type ClientFactory struct {
	dbConfig config.DatabaseConfig
}

// NewClientFactory creates a new client factory with database configuration
func NewClientFactory(dbConfig config.DatabaseConfig) *ClientFactory {
	return &ClientFactory{
		dbConfig: dbConfig,
	}
}

// NewClientFactoryFromEnv creates a client factory using environment variables
// This is the most common way modules will create clients
func NewClientFactoryFromEnv() (*ClientFactory, error) {
	dbConfig, err := config.NewDatabaseConfigFromEnv()
	if err != nil {
		return nil, datastore.NewConfigurationError(
			"", // Provider determined by DATASTORE_PROVIDER environment variable
			"failed to load database configuration from environment",
			err,
		)
	}

	return NewClientFactory(dbConfig), nil
}

// NewClientFactoryFromEnvWithCertPath creates a client factory with custom certificate path
func NewClientFactoryFromEnvWithCertPath(certMountPath string) (*ClientFactory, error) {
	dbConfig, err := config.NewDatabaseConfigFromEnvWithDefaults(certMountPath)
	if err != nil {
		return nil, datastore.NewConfigurationError(
			"", // Provider determined by DATASTORE_PROVIDER environment variable
			"failed to load database configuration from environment",
			err,
		).WithMetadata("certMountPath", certMountPath)
	}

	return NewClientFactory(dbConfig), nil
}

// CreateDatabaseClient creates a new database client
// Routes to the appropriate client implementation based on DATASTORE_PROVIDER environment variable
func (f *ClientFactory) CreateDatabaseClient(ctx context.Context) (client.DatabaseClient, error) {
	provider := os.Getenv("DATASTORE_PROVIDER")

	switch provider {
	case string(datastore.ProviderPostgreSQL):
		return f.createPostgreSQLDatabaseClient(ctx, func(uri string) (*sql.DB, error) {
			return otelsql.Open("postgres", uri,
				otelsql.WithAttributes(semconv.DBSystemPostgreSQL),
				otelsql.WithTracerProvider(tracing.GetChildOnlyTracerProvider()))
		})

	case string(datastore.ProviderMongoDB), "":
		// Default to MongoDB for backward compatibility
		return client.NewMongoDBClient(ctx, f.dbConfig)

	default:
		return nil, datastore.NewConfigurationError(
			datastore.DataStoreProvider(provider),
			"unsupported datastore provider",
			fmt.Errorf("provider '%s' is not supported", provider),
		).WithMetadata("supportedProviders", []string{"mongodb", "postgresql"})
	}
}

func (f *ClientFactory) createPostgreSQLDatabaseClient(
	ctx context.Context, open func(string) (*sql.DB, error),
) (client.DatabaseClient, error) {
	db, err := open(f.dbConfig.GetConnectionURI())
	if err != nil {
		return nil, datastore.NewConnectionError(
			datastore.ProviderPostgreSQL,
			"failed to open PostgreSQL connection",
			err,
		)
	}

	// Test the connection, and wait for a PostgreSQL that refuses it for now
	if err := pingUntilConnected(ctx, db, f.dbConfig.GetTimeoutConfig()); err != nil {
		db.Close()

		return nil, datastore.NewConnectionError(
			datastore.ProviderPostgreSQL,
			"failed to connect to PostgreSQL",
			err,
		)
	}

	// Bound the connection pool so DATASTORE_MAX_CONNECTIONS takes effect
	// on this path too, with the
	// same idle and lifetime defaults NewPostgreSQLStore applies.
	providers_postgresql.ConfigureConnectionPool(db, nil)

	// Return the provider's PostgreSQL database client which has health event field extraction
	tableName := f.dbConfig.GetCollectionName() // In PostgreSQL context, collection = table

	return providers_postgresql.NewOwnedPostgreSQLDatabaseClient(ctx, db, tableName), nil
}

// pingRetryMaxDelay caps the pause between two pings while PostgreSQL refuses
// the connection.
const pingRetryMaxDelay = 30 * time.Second

// pingLastAttemptLead is how long before the ping timeout the last ping goes
// out, so that PostgreSQL still has time to answer it.
const pingLastAttemptLead = time.Second

// pingUntilConnected pings PostgreSQL until a ping succeeds, as the MongoDB
// client does at start, and gives up once the ping timeout passes
// (MONGODB_PING_TIMEOUT_TOTAL_SECONDS, 300 seconds by default). The first
// pause is the ping interval (MONGODB_PING_INTERVAL_SECONDS, 5 seconds by
// default), and each pause after it is twice as long, up to
// pingRetryMaxDelay, with jitter. A pause that would end past the timeout is
// cut short, so the last ping goes out pingLastAttemptLead before the timeout.
// Every node's platform connector connects here when its pod starts, and
// PostgreSQL refuses connections for a while when all its connection slots
// are taken or while it restarts. A start that ended on the first refusal
// would restart the pod, and kubelet waits longer after each restart. Every
// refused attempt costs PostgreSQL a new backend, so the growing, jittered
// pauses keep a fleet that starts together from flooding it with attempts.
func pingUntilConnected(ctx context.Context, db *sql.DB, timeouts config.TimeoutConfig) error {
	if timeouts == nil {
		return db.PingContext(ctx)
	}

	interval := time.Duration(timeouts.GetPingIntervalSeconds()) * time.Second
	timeout := time.Duration(timeouts.GetPingTimeoutSeconds()) * time.Second
	deadline := time.Now().Add(timeout)
	nextDelay := wait.Backoff{Duration: interval, Factor: 2, Jitter: 0.5, Steps: 32, Cap: pingRetryMaxDelay}.DelayFunc()

	// The deadline bounds a ping too, so a host that does not answer at all
	// cannot hold the start past the timeout.
	pingCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	for attempt := 1; ; attempt++ {
		err := pingWithin(pingCtx, db)
		if err == nil {
			if attempt > 1 {
				slog.InfoContext(ctx, "Connected to PostgreSQL after retrying", "attempts", attempt)
			}

			return nil
		}

		remaining := time.Until(deadline) - pingLastAttemptLead
		if ctx.Err() != nil || interval <= 0 || remaining <= 0 {
			return fmt.Errorf("gave up after %d attempts in %s: %w", attempt, timeout, err)
		}

		delay := min(nextDelay(), remaining)

		slog.WarnContext(ctx, "Could not connect to PostgreSQL, retrying",
			"error", err, "attempt", attempt, "retryDelay", delay, "timeout", timeout)

		timer := time.NewTimer(delay)

		select {
		case <-ctx.Done():
			timer.Stop()

			return fmt.Errorf("stopped waiting for PostgreSQL after %d attempts: %w", attempt, errors.Join(err, ctx.Err()))
		case <-timer.C:
		}
	}
}

// pingWithin pings PostgreSQL and stops waiting for the answer when ctx ends.
// lib/pq follows ctx only while it dials. A server that takes the connection
// and then says nothing would otherwise hold the ping, and the start with it,
// for as long as it keeps the connection open.
func pingWithin(ctx context.Context, db *sql.DB) error {
	answer := make(chan error, 1)

	go func() { answer <- db.PingContext(ctx) }()

	select {
	case err := <-answer:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// CreateCollectionClient creates a new collection-specific client
func (f *ClientFactory) CreateCollectionClient(ctx context.Context) (client.CollectionClient, error) {
	return client.NewMongoDBCollectionClient(ctx, f.dbConfig)
}

// CreateChangeStreamWatcher creates a change stream watcher with the given configuration
// It requires an existing database client to avoid creating duplicate clients
// Supports both MongoDB (native change streams) and PostgreSQL (polling-based change detection)
func (f *ClientFactory) CreateChangeStreamWatcher(
	ctx context.Context,
	dbClient client.DatabaseClient,
	clientName string,
	pipeline any,
) (client.ChangeStreamWatcher, error) {
	provider := os.Getenv("DATASTORE_PROVIDER")
	providerType := datastore.DataStoreProvider(provider)

	if providerType == "" {
		providerType = datastore.ProviderMongoDB // Default to MongoDB for backward compatibility
	}

	tokenConfig, err := config.TokenConfigFromEnv(clientName)
	if err != nil {
		return nil, datastore.NewConfigurationError(
			providerType,
			"failed to create token configuration",
			err,
		).WithMetadata("clientName", clientName)
	}

	// Convert database-agnostic pipeline to provider-specific format if needed
	// For MongoDB: converts to mongo.Pipeline
	// For PostgreSQL: pipeline is used for filtering events (keep as-is)
	var providerPipeline any

	if providerType == datastore.ProviderMongoDB {
		convertedPipeline, err := convertToMongoPipeline(pipeline)
		if err != nil {
			return nil, datastore.NewValidationError(
				providerType,
				"failed to convert pipeline format",
				err,
			).WithMetadata("pipeline", pipeline)
		}

		providerPipeline = convertedPipeline
	} else {
		// For PostgreSQL and other providers, use the pipeline as-is
		providerPipeline = pipeline
	}

	clientTokenConfig := client.TokenConfig{
		ClientName:      tokenConfig.ClientName,
		TokenDatabase:   tokenConfig.TokenDatabase,
		TokenCollection: tokenConfig.TokenCollection,
	}

	resumeControlDecision, err := client.ResetResumeTokenOnStartIfConfigured(ctx, dbClient, clientTokenConfig)
	if err != nil {
		return nil, datastore.NewConfigurationError(
			providerType,
			"failed to reset change stream resume token on startup",
			err,
		).WithMetadata("clientName", clientName).WithMetadata("tokenConfig", tokenConfig)
	}

	watcher, err := dbClient.NewChangeStreamWatcher(ctx, clientTokenConfig, providerPipeline)
	if err != nil {
		return nil, datastore.NewChangeStreamError(
			providerType,
			"failed to create change stream watcher",
			err,
		).WithMetadata("clientName", clientName).WithMetadata("tokenConfig", tokenConfig)
	}

	wrapped := client.NewChangeStreamWatcherWithResumeControl(watcher, resumeControlDecision)

	// Every consumer that builds its watcher through this factory registers here, including
	// event-exporter, which reaches neither provider adapter. The default registry is correct
	// for those; consumers serving their own registry register again via their adapter, and
	// registration is idempotent per registry and client.
	client.RegisterChangeStreamLag(nil, clientName, wrapped)

	return wrapped, nil
}

// GetDatabaseConfig returns the database configuration used by this factory
func (f *ClientFactory) GetDatabaseConfig() config.DatabaseConfig {
	return f.dbConfig
}

// convertToMongoPipeline converts various pipeline types to MongoDB-compatible pipeline
func convertToMongoPipeline(pipeline any) (any, error) {
	switch p := pipeline.(type) {
	case datastore.Pipeline:
		// Use the client package conversion function to avoid circular imports
		return client.ConvertAgnosticPipelineToMongo(p)
	case []any:
		// Convert []interface{} to mongo.Pipeline for change streams
		// This handles pipelines created by client.NewPipelineBuilder()
		mongoPipeline := make([]map[string]any, len(p))

		for i, stage := range p {
			if stageMap, ok := stage.(map[string]any); ok {
				mongoPipeline[i] = stageMap
			} else {
				return nil, fmt.Errorf("invalid pipeline stage type: %T", stage)
			}
		}

		return mongoPipeline, nil
	default:
		// Assume it's already a MongoDB pipeline (backward compatibility)
		return pipeline, nil
	}
}
