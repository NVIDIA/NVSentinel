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

package client

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"sigs.k8s.io/controller-runtime/pkg/certwatcher"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/nvidia/nvsentinel/data-models/pkg/model"
	"github.com/nvidia/nvsentinel/store-client/pkg/config"
	"github.com/nvidia/nvsentinel/store-client/pkg/datastore"
	mongoWatcher "github.com/nvidia/nvsentinel/store-client/pkg/datastore/providers/mongodb/watcher"
	"github.com/nvidia/nvsentinel/store-client/pkg/lagstate"
)

// mongoEvent implements the Event interface for MongoDB
type mongoEvent struct {
	rawEvent mongoWatcher.Event
}

// UpdatedFields exposes change-stream update metadata to optional consumers.
func (e *mongoEvent) UpdatedFields() map[string]any {
	description, ok := mongoUpdateDescription(e.rawEvent["updateDescription"])
	if !ok {
		return nil
	}

	updated := make(map[string]any)
	copyMongoUpdatedFields(updated, description["updatedFields"])
	addMongoRemovedFields(updated, description["removedFields"])

	if len(updated) == 0 {
		return nil
	}

	return updated
}

func mongoUpdateDescription(value any) (map[string]any, bool) {
	switch description := value.(type) {
	case map[string]any:
		return description, true
	case bson.M:
		return map[string]any(description), true
	default:
		return nil, false
	}
}

func copyMongoUpdatedFields(updated map[string]any, value any) {
	switch fields := value.(type) {
	case map[string]any:
		maps.Copy(updated, fields)
	case bson.M:
		maps.Copy(updated, map[string]any(fields))
	}
}

func addMongoRemovedFields(updated map[string]any, value any) {
	var removedValues []any

	switch removed := value.(type) {
	case []string:
		for _, field := range removed {
			updated[field] = nil
		}
	case bson.A:
		removedValues = removed
	case []any:
		removedValues = removed
	}

	for _, removed := range removedValues {
		if field, ok := removed.(string); ok {
			updated[field] = nil
		}
	}
}

func (e *mongoEvent) GetDocumentID() (string, error) {
	fullDocument, ok := e.rawEvent["fullDocument"]
	if !ok {
		return "", datastore.NewValidationError(
			datastore.ProviderMongoDB,
			"error extracting fullDocument from event",
			nil,
		).WithMetadata("eventKeys", getMapKeys(e.rawEvent))
	}

	// Convert to bson.M for internal processing - handle both bson.M and map[string]interface{}
	var document bson.M

	switch v := fullDocument.(type) {
	case bson.M:
		document = bson.M(v)
	case map[string]any:
		document = bson.M(v)
	default:
		return "", datastore.NewValidationError(
			datastore.ProviderMongoDB,
			"fullDocument has unsupported type",
			nil,
		).WithMetadata("type", fmt.Sprintf("%T", fullDocument))
	}

	objectID, ok := document[fieldID].(bson.ObjectID)
	if !ok {
		return "", datastore.NewValidationError(
			datastore.ProviderMongoDB,
			"error extracting _id from document",
			nil,
		).WithMetadata("documentKeys", getMapKeys(document))
	}

	return objectID.Hex(), nil
}

// GetRecordUUID returns the record UUID.
// For MongoDB, this is the same as GetDocumentID since MongoDB's _id is the primary identifier.
func (e *mongoEvent) GetRecordUUID() (string, error) {
	return e.GetDocumentID()
}

func (e *mongoEvent) GetNodeName() (string, error) {
	fullDocument, ok := e.rawEvent["fullDocument"]
	if !ok {
		return "", datastore.NewValidationError(
			datastore.ProviderMongoDB,
			"error extracting fullDocument from event",
			nil,
		).WithMetadata("eventKeys", getMapKeys(e.rawEvent))
	}

	// Convert to bson.M for internal processing - handle both bson.M and map[string]interface{}
	var document bson.M

	switch v := fullDocument.(type) {
	case bson.M:
		document = bson.M(v)
	case map[string]any:
		document = bson.M(v)
	default:
		return "", datastore.NewValidationError(
			datastore.ProviderMongoDB,
			"fullDocument has unsupported type",
			nil,
		).WithMetadata("type", fmt.Sprintf("%T", fullDocument))
	}

	healthEvent, ok := document["healthevent"].(bson.M)
	if !ok {
		return "", datastore.NewValidationError(
			datastore.ProviderMongoDB,
			"error extracting healthevent from document",
			nil,
		).WithMetadata("documentKeys", getMapKeys(document))
	}

	nodeName, ok := healthEvent["nodename"].(string)
	if !ok {
		return "", datastore.NewValidationError(
			datastore.ProviderMongoDB,
			"error extracting nodename from healthevent",
			nil,
		).WithMetadata("healthEventKeys", getMapKeys(healthEvent))
	}

	return nodeName, nil
}

func (e *mongoEvent) GetResumeToken() []byte {
	// Extract the resume token that was captured when the event was received
	// This token is added by the ChangeStreamWatcher in processNextEvent
	token, ok := e.rawEvent["_resumeToken"]
	if !ok {
		// If no token was found, return empty (caller will fall back to cursor position)
		return []byte{}
	}

	// MongoDB resume tokens can be various types (Binary, string, etc.)
	// Try to extract as byte array
	switch v := token.(type) {
	case bson.Raw:
		return v
	case []byte:
		return v
	case bson.Binary:
		return v.Data
	case bson.RawValue:
		data, err := bson.Marshal(v)
		if err == nil {
			return data
		}
	default:
		// Try to marshal whatever type it is
		data, err := bson.Marshal(v)
		if err == nil {
			return data
		}
	}

	return []byte{}
}

func (e *mongoEvent) UnmarshalDocument(v any) error {
	// Extract fullDocument from the MongoDB change event
	fullDocument, ok := e.rawEvent["fullDocument"]
	if !ok {
		return datastore.NewValidationError(
			datastore.ProviderMongoDB,
			"error extracting fullDocument from event",
			nil,
		).WithMetadata("eventKeys", getMapKeys(e.rawEvent))
	}

	// Convert to bson.M for internal processing - handle both bson.M and map[string]interface{}
	var document bson.M

	switch v := fullDocument.(type) {
	case bson.M:
		document = bson.M(v)
	case map[string]any:
		document = bson.M(v)
	default:
		return datastore.NewValidationError(
			datastore.ProviderMongoDB,
			"fullDocument has unsupported type",
			nil,
		).WithMetadata("type", fmt.Sprintf("%T", fullDocument))
	}

	// Marshal and unmarshal through BSON to convert to the target type
	bsonBytes, err := bson.Marshal(document)
	if err != nil {
		return datastore.NewSerializationError(
			datastore.ProviderMongoDB,
			"error marshaling BSON for event",
			err,
		)
	}

	if err := bson.Unmarshal(bsonBytes, v); err != nil {
		return datastore.NewSerializationError(
			datastore.ProviderMongoDB,
			fmt.Sprintf("error unmarshaling BSON into type %T", v),
			err,
		)
	}

	// Normalize MongoDB-specific types to standard Go types AFTER unmarshaling
	// This is necessary because bson.Unmarshal into map[string]interface{} preserves MongoDB types
	if targetMap, ok := v.(*map[string]any); ok && targetMap != nil {
		normalizeMongoTypes(*targetMap)
	}

	return nil
}

// Legacy pipeline builders for backward compatibility
// Deprecated: Use BuildInsertOnlyPipelineAgnostic() instead for database-agnostic support

// BuildQuarantineUpdatePipeline creates a MongoDB-specific pipeline for quarantine updates
//
// Deprecated: Use BuildQuarantineUpdatePipelineAgnostic() instead
func BuildQuarantineUpdatePipeline() any {
	return mongo.Pipeline{
		bson.D{{Key: opMatch, Value: bson.D{
			{Key: fieldOperationType, Value: "update"},
			{Key: "$or", Value: bson.A{
				bson.D{{Key: fieldUpdatedFields,
					Value: bson.D{{Key: nodeQuarantinedStatusField, Value: model.Quarantined}}}},
				bson.D{{Key: fieldUpdatedFields,
					Value: bson.D{{Key: nodeQuarantinedStatusField, Value: model.AlreadyQuarantined}}}},
				bson.D{{Key: fieldUpdatedFields,
					Value: bson.D{{Key: nodeQuarantinedStatusField, Value: model.UnQuarantined}}}},
			}},
		}}},
	}
}

// New database-agnostic pipeline builders using the new types

// BuildAllHealthEventInsertsPipeline creates a pipeline that watches for all health event inserts
// This is used by fault-quarantine to detect all new health events without filtering
//
// Deprecated: Use GetPipelineBuilder().BuildAllHealthEventInsertsPipeline() instead.
// This function is maintained for backward compatibility and will be removed in a future version.
func BuildAllHealthEventInsertsPipeline() datastore.Pipeline {
	builder := GetPipelineBuilder()
	return builder.BuildAllHealthEventInsertsPipeline()
}

// BuildNodeQuarantineStatusUpdatesPipeline creates a pipeline that watches for node quarantine status changes
// This is used by node-drainer to detect when nodes are quarantined/unquarantined and need draining
//
// Deprecated: Use GetPipelineBuilder().BuildNodeQuarantineStatusPipeline() instead.
// This function is maintained for backward compatibility and will be removed in a future version.
// The new PipelineBuilder interface provides database-specific optimizations for MongoDB and PostgreSQL.
func BuildNodeQuarantineStatusUpdatesPipeline() datastore.Pipeline {
	// For backward compatibility, use the PipelineBuilder interface
	// This ensures the correct pipeline is selected based on the database provider
	builder := GetPipelineBuilder()
	return builder.BuildNodeQuarantineStatusPipeline()
}

// BuildProcessableNonFatalUnhealthyInsertsPipeline creates a pipeline that watches for non-fatal,
// unhealthy EXECUTE_REMEDIATION and STORE_AND_ANALYSE events for health-events-analyzer input.
//
// Deprecated: Use GetPipelineBuilder().BuildProcessableNonFatalUnhealthyInsertsPipeline() instead.
// This function is maintained for backward compatibility and will be removed in a future version.
func BuildProcessableNonFatalUnhealthyInsertsPipeline() datastore.Pipeline {
	builder := GetPipelineBuilder()
	return builder.BuildProcessableNonFatalUnhealthyInsertsPipeline()
}

// BuildQuarantinedAndDrainedNodesPipeline creates a pipeline that watches for nodes ready for remediation
// This watches for updates where both quarantine and eviction status indicate the node is ready for reboot,
// or where the node has been unquarantined and needs cleanup, or where quarantine was cancelled
//
// Deprecated: Use GetPipelineBuilder().BuildQuarantinedAndDrainedNodesPipeline() instead.
// This function is maintained for backward compatibility and will be removed in a future version.
func BuildQuarantinedAndDrainedNodesPipeline() datastore.Pipeline {
	builder := GetPipelineBuilder()
	return builder.BuildQuarantinedAndDrainedNodesPipeline()
}

// MongoDBClient implements DatabaseClient for MongoDB
type MongoDBClient struct {
	client            *mongo.Client
	database          string
	collection        string
	mongoCol          *mongo.Collection
	config            config.DatabaseConfig
	certWatcher       *certwatcher.CertWatcher
	certWatcherCancel context.CancelFunc
}

// MongoDBCollectionClient implements CollectionClient for MongoDB
type MongoDBCollectionClient struct {
	*MongoDBClient
}

// mongoMaxPoolSize is the shared connection pool bound as the driver option
// takes it; zero keeps the driver default of 100.
func mongoMaxPoolSize() uint64 {
	size := datastore.MaxConnections(nil)
	if size <= 0 {
		return 0
	}

	return uint64(size)
}

// NewMongoDBClient creates a new MongoDB client from database configuration
func NewMongoDBClient(ctx context.Context, dbConfig config.DatabaseConfig) (*MongoDBClient, error) {
	// Convert to the existing MongoDBConfig format for backward compatibility
	mongoConfig := mongoWatcher.MongoDBConfig{
		URI:        dbConfig.GetConnectionURI(),
		Database:   dbConfig.GetDatabaseName(),
		Collection: dbConfig.GetCollectionName(),
		ClientTLSCertConfig: mongoWatcher.MongoDBClientTLSCertConfig{
			TlsCertPath: dbConfig.GetCertConfig().GetCertPath(),
			TlsKeyPath:  dbConfig.GetCertConfig().GetKeyPath(),
			CaCertPath:  dbConfig.GetCertConfig().GetCACertPath(),
		},
		TotalPingTimeoutSeconds:          dbConfig.GetTimeoutConfig().GetPingTimeoutSeconds(),
		TotalPingIntervalSeconds:         dbConfig.GetTimeoutConfig().GetPingIntervalSeconds(),
		TotalCACertTimeoutSeconds:        dbConfig.GetTimeoutConfig().GetCACertTimeoutSeconds(),
		TotalCACertIntervalSeconds:       dbConfig.GetTimeoutConfig().GetCACertIntervalSeconds(),
		ChangeStreamRetryDeadlineSeconds: dbConfig.GetTimeoutConfig().GetChangeStreamRetryDeadlineSeconds(),
		ChangeStreamRetryIntervalSeconds: dbConfig.GetTimeoutConfig().GetChangeStreamRetryIntervalSeconds(),
		AppName:                          dbConfig.GetAppName(),
		MaxPoolSize:                      mongoMaxPoolSize(),
	}

	// Initialize certificate watcher if rotation is enabled
	var (
		certWatcher *certwatcher.CertWatcher
		cwCancel    context.CancelFunc = func() {}
	)

	if config.IsCertRotationEnabled() {
		slog.Info("Certificate rotation enabled, initializing certificate watcher")

		certConfig := dbConfig.GetCertConfig()

		// Set controller-runtime logger to use slog
		ctrllog.SetLogger(logr.FromSlogHandler(slog.Default().Handler()))

		cw, err := certwatcher.New(certConfig.GetCertPath(), certConfig.GetKeyPath())
		if err != nil {
			cwCancel()

			return nil, datastore.NewConnectionError(
				datastore.ProviderMongoDB,
				"failed to initialize certificate watcher",
				err,
			)
		}

		cwCtx, cancel := context.WithCancel(context.Background())
		cwCancel = cancel

		// Start watching for certificate changes in a goroutine.
		// cw.Start() blocks until the context is cancelled, so we must run it
		// in the background to avoid blocking the client initialization.
		go func() {
			if err := cw.Start(cwCtx); err != nil {
				slog.Error("Certificate watcher stopped with error", "error", err)
			}
		}()

		certWatcher = cw
		mongoConfig.CertWatcher = cw

		slog.Info("Certificate watcher started successfully")
	}

	// Use the existing GetCollectionClient function for consistency
	mongoCol, err := mongoWatcher.GetCollectionClient(ctx, mongoConfig)
	if err != nil {
		cwCancel()

		return nil, datastore.NewConnectionError(
			datastore.ProviderMongoDB,
			"failed to create MongoDB collection client",
			err,
		)
	}

	// Extract the client from the collection
	client := mongoCol.Database().Client()

	return &MongoDBClient{
		client:            client,
		database:          dbConfig.GetDatabaseName(),
		collection:        dbConfig.GetCollectionName(),
		mongoCol:          mongoCol,
		config:            dbConfig,
		certWatcher:       certWatcher,
		certWatcherCancel: cwCancel,
	}, nil
}

// NewMongoDBCollectionClient creates a collection-specific client
func NewMongoDBCollectionClient(ctx context.Context, dbConfig config.DatabaseConfig) (*MongoDBCollectionClient, error) {
	mongoClient, err := NewMongoDBClient(ctx, dbConfig)
	if err != nil {
		return nil, err
	}

	return &MongoDBCollectionClient{
		MongoDBClient: mongoClient,
	}, nil
}

// UpdateDocumentStatus updates a specific status field in a document
// This consolidates the common pattern used across all modules
func (c *MongoDBClient) UpdateDocumentStatus(
	ctx context.Context, documentID string, statusPath string, status any,
) error {
	objectID, err := bson.ObjectIDFromHex(documentID)
	if err != nil {
		return datastore.NewValidationError(
			datastore.ProviderMongoDB,
			fmt.Sprintf("invalid document ID %s", documentID),
			err,
		).WithMetadata("documentID", documentID)
	}

	filter := bson.M{fieldID: objectID}

	// Determine if this is a nested field path (e.g., nodeQuarantinedStatusField)
	// or a base path with a struct (e.g., "healtheventstatus" with HealthEventStatus)
	var updateFields bson.M
	if c.isNestedFieldPath(statusPath) {
		// Direct field update for convenience functions (e.g., UpdateHealthEventNodeQuarantineStatus)
		updateFields = c.buildDirectFieldUpdate(statusPath, status)
	} else {
		// Granular struct update for store methods (e.g., UpdateHealthEventStatus)
		updateFields = c.buildStructFieldUpdates(statusPath, status)
	}

	update := bson.M{opSet: updateFields}

	_, err = c.mongoCol.UpdateOne(ctx, filter, update)
	if err != nil {
		return datastore.NewUpdateError(
			datastore.ProviderMongoDB,
			fmt.Sprintf("failed to update document %s status at path %s", documentID, statusPath),
			err,
		).WithMetadata("documentID", documentID).
			WithMetadata("statusPath", statusPath)
	}

	return nil
}

// UpdateDocumentStatusFields updates multiple status fields in a document in one operation.
func (c *MongoDBClient) UpdateDocumentStatusFields(
	ctx context.Context, documentID string, fields map[string]any,
) error {
	if len(fields) == 0 {
		return nil
	}

	objectID, err := bson.ObjectIDFromHex(documentID)
	if err != nil {
		return datastore.NewValidationError(
			datastore.ProviderMongoDB,
			fmt.Sprintf("invalid document ID %s", documentID),
			err,
		).WithMetadata("documentID", documentID)
	}

	filter := bson.M{fieldID: objectID}
	update := bson.M{opSet: fields}

	_, err = c.mongoCol.UpdateOne(ctx, filter, update)
	if err != nil {
		return datastore.NewUpdateError(
			datastore.ProviderMongoDB,
			fmt.Sprintf("failed to update document %s fields", documentID),
			err,
		).WithMetadata("documentID", documentID)
	}

	return nil
}

// isNestedFieldPath determines if the status path is a nested field path (contains ".")
// Used to distinguish between direct field updates and struct-based updates
func (c *MongoDBClient) isNestedFieldPath(statusPath string) bool {
	return strings.Contains(statusPath, ".")
}

// buildDirectFieldUpdate creates a direct field update for a specific nested path
// Used by convenience functions like UpdateHealthEventNodeQuarantineStatus
// Example: statusPath=nodeQuarantinedStatusField, status="Quarantined"
//
//	→ {nodeQuarantinedStatusField: "Quarantined"}
func (c *MongoDBClient) buildDirectFieldUpdate(statusPath string, status any) bson.M {
	return bson.M{statusPath: status}
}

// buildStructFieldUpdates extracts individual fields from a status struct for granular updates
// This prevents overwriting other fields when doing partial status updates
// Used by store methods like UpdateHealthEventStatus
// Example: statusPath="healtheventstatus", status=HealthEventStatus{FaultRemediated: &faultRemediated}
//
//	→ {"healtheventstatus.faultremediated": {"value": true}}
func (c *MongoDBClient) buildStructFieldUpdates(basePath string, status any) bson.M {
	updateFields := bson.M{}

	// Try to extract fields from HealthEventStatus struct
	healthStatus, ok := status.(datastore.HealthEventStatus)
	if !ok {
		// Type assertion failed - this could be a different status type (e.g., maintenance events)
		// Fall back to updating the whole object for backward compatibility
		updateFields[basePath] = status

		return updateFields
	}

	// Only update fields that are explicitly set (non-nil for pointers, non-zero for values).
	// Timestamps and bools are stored in protobuf-compatible format so they can be
	// deserialized into the proto types used by model.HealthEventWithStatus
	// (timestamppb.Timestamp expects {seconds, nanos}; wrapperspb.BoolValue expects {value}).
	addQuarantineFieldUpdates(updateFields, basePath, healthStatus)
	addDrainFieldUpdates(updateFields, basePath, healthStatus)
	addRemediationFieldUpdates(updateFields, basePath, healthStatus)

	return updateFields
}

// addQuarantineFieldUpdates sets the status fields that fault-quarantine owns.
func addQuarantineFieldUpdates(updateFields bson.M, basePath string, healthStatus datastore.HealthEventStatus) {
	if healthStatus.NodeQuarantined != nil {
		updateFields[basePath+".nodequarantined"] = string(*healthStatus.NodeQuarantined)
	}

	if healthStatus.QuarantineFinishTimestamp != nil {
		updateFields[basePath+".quarantinefinishtimestamp"] = map[string]any{
			fieldTimestampSecs:  healthStatus.QuarantineFinishTimestamp.Seconds,
			fieldTimestampNanos: healthStatus.QuarantineFinishTimestamp.Nanos,
		}
	}
}

// addDrainFieldUpdates sets the status fields that node-drainer owns.
// A nil drain decision is skipped, so an update that does not carry one keeps the recorded decision.
func addDrainFieldUpdates(updateFields bson.M, basePath string, healthStatus datastore.HealthEventStatus) {
	if healthStatus.UserPodsEvictionStatus.Status != "" {
		updateFields[basePath+".userpodsevictionstatus.status"] = string(healthStatus.UserPodsEvictionStatus.Status)

		if healthStatus.UserPodsEvictionStatus.Message != "" {
			updateFields[basePath+".userpodsevictionstatus.message"] = healthStatus.UserPodsEvictionStatus.Message
		}

		if len(healthStatus.UserPodsEvictionStatus.Metadata) > 0 {
			updateFields[basePath+".userpodsevictionstatus.metadata"] = healthStatus.UserPodsEvictionStatus.Metadata
		}
	}

	if healthStatus.DrainFinishTimestamp != nil {
		updateFields[basePath+".drainfinishtimestamp"] = map[string]any{
			fieldTimestampSecs:  healthStatus.DrainFinishTimestamp.Seconds,
			fieldTimestampNanos: healthStatus.DrainFinishTimestamp.Nanos,
		}
	}

	if healthStatus.DrainDecision != nil {
		updateFields[basePath+".draindecision"] = healthStatus.DrainDecision
	}
}

// addRemediationFieldUpdates sets the status fields that fault-remediation owns.
// A nil remediation decision is skipped, so an update that does not carry one keeps the recorded decision.
func addRemediationFieldUpdates(updateFields bson.M, basePath string, healthStatus datastore.HealthEventStatus) {
	if healthStatus.FaultRemediated != nil {
		updateFields[basePath+".faultremediated"] = map[string]any{
			"value": *healthStatus.FaultRemediated,
		}
	}

	if healthStatus.LastRemediationTimestamp != nil {
		updateFields[basePath+".lastremediationtimestamp"] = map[string]any{
			fieldTimestampSecs:  healthStatus.LastRemediationTimestamp.Seconds,
			fieldTimestampNanos: healthStatus.LastRemediationTimestamp.Nanos,
		}
	}

	if healthStatus.RemediationDecision != nil {
		updateFields[basePath+".remediationdecision"] = healthStatus.RemediationDecision
	}
}

// resolveMongoFilter converts a *query.Builder (or any type implementing ToMongo())
// to a MongoDB filter map so the driver can BSON-marshal it correctly.
// Plain map[string]interface{} filters pass through unchanged.
func resolveMongoFilter(filter any) any {
	if b, ok := filter.(interface{ ToMongo() map[string]any }); ok {
		return b.ToMongo()
	}

	return filter
}

func resolveMongoUpdate(update any) any {
	if builder, ok := update.(interface{ ToMongoPipeline() []any }); ok {
		return builder.ToMongoPipeline()
	}

	return update
}

// UpdateDocument performs a general update operation
func (c *MongoDBClient) UpdateDocument(
	ctx context.Context, filter any, update any,
) (*UpdateResult, error) {
	mongoUpdate := resolveMongoUpdate(update)

	return c.executeUpdate(ctx, "db.update_document", filter, mongoUpdate,
		func(ctx context.Context) (*mongo.UpdateResult, error) {
			return c.mongoCol.UpdateOne(ctx, resolveMongoFilter(filter), mongoUpdate)
		})
}

// UpdateManyDocuments performs a general update operation on multiple documents
func (c *MongoDBClient) UpdateManyDocuments(
	ctx context.Context, filter any, update any,
) (*UpdateResult, error) {
	mongoUpdate := resolveMongoUpdate(update)

	return c.executeUpdate(ctx, "db.update_many_documents", filter, mongoUpdate,
		func(ctx context.Context) (*mongo.UpdateResult, error) {
			return c.mongoCol.UpdateMany(ctx, resolveMongoFilter(filter), mongoUpdate)
		})
}

// executeUpdate is the shared implementation for UpdateDocument and UpdateManyDocuments.
func (c *MongoDBClient) executeUpdate(
	ctx context.Context, _ string,
	filter any, update any,
	fn func(ctx context.Context) (*mongo.UpdateResult, error),
) (*UpdateResult, error) {
	result, err := fn(ctx)
	if err != nil {
		return nil, datastore.NewUpdateError(
			datastore.ProviderMongoDB,
			"failed to execute update",
			err,
		).WithMetadata("filter", filter).WithMetadata("update", update)
	}

	return &UpdateResult{
		MatchedCount:  result.MatchedCount,
		ModifiedCount: result.ModifiedCount,
		UpsertedCount: result.UpsertedCount,
		UpsertedID:    result.UpsertedID,
	}, nil
}

// UpsertDocument performs an upsert operation
func (c *MongoDBClient) UpsertDocument(
	ctx context.Context, filter any, document any,
) (*UpdateResult, error) {
	opts := options.UpdateOne().SetUpsert(true)
	update := bson.M{opSet: document}

	result, err := c.mongoCol.UpdateOne(ctx, resolveMongoFilter(filter), update, opts)
	if err != nil {
		return nil, datastore.NewInsertError(
			datastore.ProviderMongoDB,
			"failed to upsert document",
			err,
		).WithMetadata("filter", filter).WithMetadata("document", document)
	}

	return &UpdateResult{
		MatchedCount:  result.MatchedCount,
		ModifiedCount: result.ModifiedCount,
		UpsertedCount: result.UpsertedCount,
		UpsertedID:    result.UpsertedID,
	}, nil
}

// FindOne finds a single document
func (c *MongoDBClient) FindOne(ctx context.Context, filter any, opts *FindOneOptions) (SingleResult, error) {
	mongoOpts := options.FindOne()

	if opts != nil {
		if opts.Sort != nil {
			mongoOpts.SetSort(opts.Sort)
		}

		if opts.Skip != nil {
			mongoOpts.SetSkip(*opts.Skip)
		}
	}

	result := c.mongoCol.FindOne(ctx, resolveMongoFilter(filter), mongoOpts)

	return &mongoSingleResult{result: result}, nil
}

// Find finds multiple documents
func (c *MongoDBClient) Find(ctx context.Context, filter any, opts *FindOptions) (Cursor, error) {
	mongoOpts := options.Find()

	if opts != nil {
		if opts.Sort != nil {
			mongoOpts.SetSort(opts.Sort)
		}

		if opts.Limit != nil {
			mongoOpts.SetLimit(*opts.Limit)
		}

		if opts.Skip != nil {
			mongoOpts.SetSkip(*opts.Skip)
		}
	}

	resolvedFilter := resolveMongoFilter(filter)

	cursor, err := c.mongoCol.Find(ctx, resolvedFilter, mongoOpts)
	if err != nil {
		return nil, datastore.NewQueryError(
			datastore.ProviderMongoDB,
			"failed to execute find query",
			err,
		).WithMetadata("filter", resolvedFilter)
	}

	return &mongoCursor{cursor: cursor}, nil
}

// CountDocuments counts documents matching the filter
func (c *MongoDBClient) CountDocuments(ctx context.Context, filter any, opts *CountOptions) (int64, error) {
	mongoOpts := options.Count()

	if opts != nil {
		if opts.Limit != nil {
			mongoOpts.SetLimit(*opts.Limit)
		}

		if opts.Skip != nil {
			mongoOpts.SetSkip(*opts.Skip)
		}
	}

	resolvedFilter := resolveMongoFilter(filter)

	count, err := c.mongoCol.CountDocuments(ctx, resolvedFilter, mongoOpts)
	if err != nil {
		return 0, datastore.NewQueryError(
			datastore.ProviderMongoDB,
			"failed to count documents",
			err,
		).WithMetadata("filter", resolvedFilter)
	}

	return count, nil
}

// Aggregate performs an aggregation query
func (c *MongoDBClient) Aggregate(ctx context.Context, pipeline any) (Cursor, error) {
	// Convert datastore.Pipeline to mongo.Pipeline if needed
	var mongoPipeline any

	switch p := pipeline.(type) {
	case datastore.Pipeline:
		convertedPipeline, err := ConvertAgnosticPipelineToMongo(p)
		if err != nil {
			return nil, datastore.NewQueryError(
				datastore.ProviderMongoDB,
				"failed to convert pipeline",
				err,
			).WithMetadata("pipeline", pipeline)
		}

		mongoPipeline = convertedPipeline
	default:
		// Use as-is for backward compatibility (mongo.Pipeline, etc.)
		mongoPipeline = pipeline
	}

	cursor, err := c.mongoCol.Aggregate(ctx, mongoPipeline)
	if err != nil {
		return nil, datastore.NewQueryError(
			datastore.ProviderMongoDB,
			"failed to execute aggregation",
			err,
		).WithMetadata("pipeline", pipeline)
	}

	return &mongoCursor{cursor: cursor}, nil
}

// Ping checks database connectivity
func (c *MongoDBClient) Ping(ctx context.Context) error {
	var result bson.M

	err := c.client.Database(c.database).RunCommand(ctx, bson.D{{Key: "ping", Value: 1}}).Decode(&result)
	if err != nil {
		return datastore.NewConnectionError(
			datastore.ProviderMongoDB,
			"failed to ping database",
			err,
		)
	}

	return nil
}

// NewChangeStreamWatcher creates a new change stream watcher using the existing implementation
func (c *MongoDBClient) NewChangeStreamWatcher(ctx context.Context, tokenConfig TokenConfig,
	pipeline any) (ChangeStreamWatcher, error) {
	// Convert to the existing configuration format
	mongoConfig := mongoWatcher.MongoDBConfig{
		URI:        c.config.GetConnectionURI(),
		Database:   c.database,
		Collection: c.collection,
		// Add TLS certificate configuration from the client's config
		ClientTLSCertConfig: mongoWatcher.MongoDBClientTLSCertConfig{
			TlsCertPath: c.config.GetCertConfig().GetCertPath(),
			TlsKeyPath:  c.config.GetCertConfig().GetKeyPath(),
			CaCertPath:  c.config.GetCertConfig().GetCACertPath(),
		},
		// Copy timeout settings from client (these should be available from config)
		TotalPingTimeoutSeconds:          c.config.GetTimeoutConfig().GetPingTimeoutSeconds(),
		TotalPingIntervalSeconds:         c.config.GetTimeoutConfig().GetPingIntervalSeconds(),
		TotalCACertTimeoutSeconds:        c.config.GetTimeoutConfig().GetCACertTimeoutSeconds(),
		TotalCACertIntervalSeconds:       c.config.GetTimeoutConfig().GetCACertIntervalSeconds(),
		ChangeStreamRetryDeadlineSeconds: c.config.GetTimeoutConfig().GetChangeStreamRetryDeadlineSeconds(),
		ChangeStreamRetryIntervalSeconds: c.config.GetTimeoutConfig().GetChangeStreamRetryIntervalSeconds(),
		CertWatcher:                      c.certWatcher,
	}

	storeTokenConfig := mongoWatcher.TokenConfig{
		ClientName:      tokenConfig.ClientName,
		TokenDatabase:   tokenConfig.TokenDatabase,
		TokenCollection: tokenConfig.TokenCollection,
	}

	// Convert pipeline to mongo.Pipeline
	// Handle both direct mongo.Pipeline and converted []map[string]interface{}
	var mongoPipeline mongo.Pipeline

	switch p := pipeline.(type) {
	case mongo.Pipeline:
		mongoPipeline = p
	case []map[string]any:
		slog.Info("Converting []map[string]interface{} to mongo.Pipeline", "length", len(p))
		// Convert from factory conversion format
		mongoPipeline = make(mongo.Pipeline, len(p))

		for i, stage := range p {
			// Convert map[string]interface{} to bson.D
			var bsonStage bson.D

			for key, value := range stage {
				bsonStage = append(bsonStage, bson.E{Key: key, Value: value})
			}

			mongoPipeline[i] = bsonStage
		}
	default:
		return nil, datastore.NewValidationError(
			datastore.ProviderMongoDB,
			"pipeline must be of type mongo.Pipeline or []map[string]interface{}",
			nil,
		).WithMetadata("actualType", fmt.Sprintf("%T", pipeline))
	}

	watcherInstance, err := mongoWatcher.NewChangeStreamWatcher(ctx, mongoConfig, storeTokenConfig, mongoPipeline)
	if err != nil {
		return nil, datastore.NewChangeStreamError(
			datastore.ProviderMongoDB,
			"failed to create change stream watcher",
			err,
		).WithMetadata("tokenConfig", tokenConfig)
	}

	return &mongoChangeStreamWatcher{watcher: watcherInstance}, nil
}

// Close closes the MongoDB client and stops the certificate watcher if running
func (c *MongoDBClient) Close(ctx context.Context) error {
	// Stop certificate watcher by canceling its context
	if c.certWatcherCancel != nil {
		c.certWatcherCancel()
	}

	return c.client.Disconnect(ctx)
}

func (c *MongoDBClient) DeleteResumeToken(ctx context.Context, tokenConfig TokenConfig) error {
	collection := c.client.Database(tokenConfig.TokenDatabase).Collection(tokenConfig.TokenCollection)
	filter := bson.M{"clientName": tokenConfig.ClientName}

	_, err := collection.DeleteOne(ctx, filter)
	if err != nil {
		return fmt.Errorf("failed to delete resume token: %w", err)
	}

	return nil
}

// DeleteManyDocuments deletes the documents that match the filter.
func (c *MongoDBClient) DeleteManyDocuments(ctx context.Context, filter any) (int64, error) {
	resolvedFilter := resolveMongoFilter(filter)

	result, err := c.mongoCol.DeleteMany(ctx, resolvedFilter)
	if err != nil {
		return 0, datastore.NewQueryError(
			datastore.ProviderMongoDB,
			"failed to delete documents",
			err,
		).WithMetadata("filter", resolvedFilter)
	}

	return result.DeletedCount, nil
}

// Collection-specific methods for MongoDBCollectionClient

func (c *MongoDBCollectionClient) GetCollectionName() string {
	return c.collection
}

func (c *MongoDBCollectionClient) GetDatabaseName() string {
	return c.database
}

// Wrapper types for MongoDB-specific implementations

type mongoSingleResult struct {
	result *mongo.SingleResult
}

func (r *mongoSingleResult) Decode(v any) error {
	return r.result.Decode(v)
}

func (r *mongoSingleResult) Err() error {
	return r.result.Err()
}

type mongoCursor struct {
	cursor *mongo.Cursor
}

func (c *mongoCursor) Next(ctx context.Context) bool {
	return c.cursor.Next(ctx)
}

func (c *mongoCursor) Decode(v any) error {
	return c.cursor.Decode(v)
}

func (c *mongoCursor) Close(ctx context.Context) error {
	return c.cursor.Close(ctx)
}

func (c *mongoCursor) All(ctx context.Context, results any) error {
	return c.cursor.All(ctx, results)
}

func (c *mongoCursor) Err() error {
	return c.cursor.Err()
}

type mongoChangeStreamWatcher struct {
	watcher   *mongoWatcher.ChangeStreamWatcher
	eventChan chan Event
	initOnce  sync.Once
}

func (w *mongoChangeStreamWatcher) Start(ctx context.Context) {
	w.watcher.Start(ctx)
}

// Events returns the event channel for this watcher.
// The returned channel is initialized once and cached, so multiple calls
// return the same channel. Safe for concurrent use.
func (w *mongoChangeStreamWatcher) Events() <-chan Event {
	w.initOnce.Do(func() {
		w.eventChan = make(chan Event)
		bsonChan := w.watcher.Events()

		go func() {
			defer close(w.eventChan)

			for rawEvent := range bsonChan {
				w.eventChan <- &mongoEvent{rawEvent: rawEvent}
			}
		}()
	})

	return w.eventChan
}

func (w *mongoChangeStreamWatcher) MarkProcessed(ctx context.Context, token []byte) error {
	return w.watcher.MarkProcessed(ctx, token)
}

func (w *mongoChangeStreamWatcher) GetUnprocessedEventCount(ctx context.Context,
	lastProcessedID string) (int64, error) {
	objectID, err := bson.ObjectIDFromHex(lastProcessedID)
	if err != nil {
		return 0, datastore.NewValidationError(
			datastore.ProviderMongoDB,
			fmt.Sprintf("invalid object ID %s", lastProcessedID),
			err,
		).WithMetadata("lastProcessedID", lastProcessedID)
	}

	return w.watcher.GetUnprocessedEventCount(ctx, objectID)
}

func (w *mongoChangeStreamWatcher) Close(ctx context.Context) error {
	return w.watcher.Close(ctx)
}

// LagState delegates to the wrapped watcher so lag survives the string/ObjectID adapter.
func (w *mongoChangeStreamWatcher) LagState() (lastEmptyBatch, lastEventRead time.Time) {
	return w.watcher.LagState()
}

var _ lagstate.Provider = (*mongoChangeStreamWatcher)(nil)

// Helper function to extract map keys for error metadata
func getMapKeys(m any) []string {
	switch v := m.(type) {
	case map[string]any:
		keys := make([]string, 0, len(v))
		for k := range v {
			keys = append(keys, k)
		}

		return keys
	case bson.M:
		keys := make([]string, 0, len(v))
		for k := range v {
			keys = append(keys, k)
		}

		return keys
	default:
		return []string{"<unable to extract keys>"}
	}
}

// ConvertAgnosticPipelineToMongo converts a database-agnostic pipeline to MongoDB pipeline
func ConvertAgnosticPipelineToMongo(pipeline datastore.Pipeline) (any, error) {
	if len(pipeline) == 0 {
		// Return an insert-only pipeline as default
		return mongo.Pipeline{
			bson.D{{Key: opMatch, Value: bson.D{
				{Key: fieldOperationType, Value: bson.D{{Key: opIn, Value: bson.A{opTypeInsert}}}},
			}}},
		}, nil
	}

	mongoPipeline := make(mongo.Pipeline, len(pipeline))

	for i, doc := range pipeline {
		mongoDoc, err := convertDocumentToBsonD(doc)
		if err != nil {
			return nil, fmt.Errorf("failed to convert document at index %d: %w", i, err)
		}

		mongoPipeline[i] = mongoDoc
	}

	return mongoPipeline, nil
}

// convertDocumentToBsonD recursively converts a datastore.Document to bson.D
func convertDocumentToBsonD(doc datastore.Document) (bson.D, error) {
	result := bson.D{}

	for _, elem := range doc {
		convertedValue, err := convertValueToBson(elem.Value)
		if err != nil {
			return nil, fmt.Errorf("failed to convert value for key %s: %w", elem.Key, err)
		}

		result = append(result, bson.E{Key: elem.Key, Value: convertedValue})
	}

	return result, nil
}

// convertValueToBson recursively converts values to BSON-compatible types
func convertValueToBson(value any) (any, error) {
	switch v := value.(type) {
	case datastore.Document:
		return convertDocumentToBsonD(v)
	case datastore.Array:
		result := bson.A{}

		for i, item := range v {
			convertedItem, err := convertValueToBson(item)
			if err != nil {
				return nil, fmt.Errorf("failed to convert array item at index %d: %w", i, err)
			}

			result = append(result, convertedItem)
		}

		return result, nil
	default:
		// For primitive types (string, int, bool, etc.), return as-is
		return v, nil
	}
}

// normalizeMongoTypes recursively converts MongoDB-specific types to standard Go types
// This ensures that modules don't have to deal with MongoDB-specific types like bson.DateTime
func normalizeMongoTypes(doc map[string]any) {
	for key, value := range doc {
		doc[key] = normalizeValue(value)
	}
}

// normalizeValue converts a single value, handling MongoDB-specific types and nested structures
//
//nolint:cyclop // flat type switch: one independent branch per BSON type
func normalizeValue(value any) any {
	switch v := value.(type) {
	case bson.DateTime:
		// Convert MongoDB DateTime to standard time.Time
		return v.Time()
	case bson.ObjectID:
		// Keep ObjectID as-is for _id fields, but could convert to string if needed
		return v
	case map[string]any:
		// Recursively normalize nested documents
		normalizeMongoTypes(v)
		return v
	case bson.M:
		// Handle bson.M (which is map[string]interface{})
		normalizeMongoTypes(v)
		return v
	case bson.D:
		// Driver v2 decodes embedded documents into bson.D rather than mirroring
		// the ancestor map type as v1 did, so flatten it back into a plain map.
		doc := make(map[string]any, len(v))
		for _, elem := range v {
			doc[elem.Key] = normalizeValue(elem.Value)
		}

		return doc
	case []any:
		// Recursively normalize arrays
		for i, item := range v {
			v[i] = normalizeValue(item)
		}

		return v
	case bson.A:
		// Handle bson.A arrays
		result := make([]any, len(v))
		for i, item := range v {
			result[i] = normalizeValue(item)
		}

		return result
	default:
		// Return primitive types as-is
		return v
	}
}
