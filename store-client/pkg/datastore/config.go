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

package datastore

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"gopkg.in/yaml.v3"
)

// LoadDatastoreConfig loads datastore configuration from environment variables and YAML
func LoadDatastoreConfig() (*DataStoreConfig, error) {
	provider := os.Getenv("DATASTORE_PROVIDER")
	//nolint:gosec // G706 - structured slog value, safely escaped by handler
	slog.Info("Loading datastore config", "provider", provider)

	if provider != "" {
		return loadConfigFromEnv(provider)
	}

	if yamlConfigStr := os.Getenv("DATASTORE_YAML"); yamlConfigStr != "" {
		return loadConfigFromYAMLString(yamlConfigStr)
	}

	if yamlPath := os.Getenv("DATASTORE_YAML_PATH"); yamlPath != "" {
		return loadDatastoreConfigFromYAMLFile(yamlPath)
	}

	return loadDefaultConfig(), nil
}

// loadConfigFromEnv loads configuration from environment variables
func loadConfigFromEnv(provider string) (*DataStoreConfig, error) {
	config := &DataStoreConfig{
		Provider: DataStoreProvider(provider),
	}

	loadConnectionConfigFromEnv(config)
	setDefaultPorts(config)
	loadOptionsFromEnv(config)

	return config, nil
}

// loadConnectionConfigFromEnv loads connection configuration from environment
func loadConnectionConfigFromEnv(config *DataStoreConfig) {
	config.Connection = ConnectionConfig{
		Host:        getEnvWithDefault("DATASTORE_HOST", "localhost"),
		Port:        0, // Will be set based on provider
		Database:    getEnvWithDefault("DATASTORE_DATABASE", "nvsentinel"),
		Username:    os.Getenv("DATASTORE_USERNAME"),
		Password:    os.Getenv("DATASTORE_PASSWORD"),
		SSLMode:     os.Getenv("DATASTORE_SSLMODE"),
		SSLCert:     os.Getenv("DATASTORE_SSLCERT"),
		SSLKey:      os.Getenv("DATASTORE_SSLKEY"),
		SSLRootCert: os.Getenv("DATASTORE_SSLROOTCERT"),
	}
}

// setDefaultPorts sets default ports based on provider
func setDefaultPorts(config *DataStoreConfig) {
	switch config.Provider {
	case ProviderMongoDB:
		setMongoDBDefaults(config)
	case ProviderPostgreSQL:
		config.Connection.Port = getEnvIntWithDefault("DATASTORE_PORT", 5432)
	case ProviderKubernetes:
		// The kubernetes provider uses the Kubernetes client configuration, not a port.
	default:
		setGenericPort(config)
	}
}

// setMongoDBDefaults sets MongoDB-specific defaults
func setMongoDBDefaults(config *DataStoreConfig) {
	config.Connection.Port = getEnvIntWithDefault("DATASTORE_PORT", 27017)

	// For MongoDB, use existing environment variables for backward compatibility
	if config.Connection.Host == "localhost" {
		if mongoURI := os.Getenv("MONGODB_URI"); mongoURI != "" {
			config.Connection.Host = mongoURI
		}
	}

	if config.Connection.Database == "nvsentinel" {
		if mongoDB := os.Getenv("MONGODB_DATABASE_NAME"); mongoDB != "" {
			config.Connection.Database = mongoDB
		}
	}

	// Set TLS config with backward compatibility for individual cert paths
	setMongoDBTLSDefaults(config)
}

// setMongoDBTLSDefaults sets MongoDB TLS configuration with backward compatibility
func setMongoDBTLSDefaults(config *DataStoreConfig) {
	// Check if TLS config is already set from generic DATASTORE_* variables
	if config.Connection.TLSConfig != nil &&
		config.Connection.TLSConfig.CAPath != "" {
		return // Already configured
	}

	// Try MONGODB_CLIENT_CERT_MOUNT_PATH first (new preferred way)
	certMountPath := os.Getenv("MONGODB_CLIENT_CERT_MOUNT_PATH")
	if certMountPath != "" {
		config.Connection.TLSConfig = &TLSConfig{
			CertPath: certMountPath + "/tls.crt",
			KeyPath:  certMountPath + "/tls.key",
			CAPath:   certMountPath + "/ca.crt",
		}

		return
	}

	// Fallback to individual cert path environment variables (legacy)
	certPath := os.Getenv("MONGODB_CLIENT_CERT_PATH")
	keyPath := os.Getenv("MONGODB_CLIENT_KEY_PATH")
	caPath := os.Getenv("MONGODB_CA_CERT_PATH")

	if certPath != "" && keyPath != "" && caPath != "" {
		config.Connection.TLSConfig = &TLSConfig{
			CertPath: certPath,
			KeyPath:  keyPath,
			CAPath:   caPath,
		}

		return
	}

	// CA-only: server certificate verification for SCRAM auth (e.g. DocumentDB, managed MongoDB).
	// Only valid when neither client cert var is set. If one is set but not the other,
	// that is a misconfiguration — log an error instead of silently downgrading to CA-only.
	if caPath != "" {
		if certPath != "" || keyPath != "" {
			slog.Error("Incomplete x509 client cert configuration: MONGODB_CA_CERT_PATH is set "+
				"alongside only one of MONGODB_CLIENT_CERT_PATH / MONGODB_CLIENT_KEY_PATH; "+
				"both must be provided together. TLS will not be configured.",
				"certPath", certPath, "keyPath", keyPath, "caPath", caPath)

			return
		}

		config.Connection.TLSConfig = &TLSConfig{
			CAPath: caPath,
		}

		return
	}

	// Final fallback: hardcoded legacy path if certs exist there
	applyLegacyTLSCertPath(config)
}

// applyLegacyTLSCertPath falls back to a hardcoded legacy certificate path for
// backward compatibility when no other TLS configuration is present.
func applyLegacyTLSCertPath(config *DataStoreConfig) {
	legacyPath := "/etc/ssl/mongo-client"

	if fileExists(legacyPath + "/ca.crt") {
		config.Connection.TLSConfig = &TLSConfig{
			CertPath: legacyPath + "/tls.crt",
			KeyPath:  legacyPath + "/tls.key",
			CAPath:   legacyPath + "/ca.crt",
		}

		slog.Info("Using legacy hardcoded certificate path for backward compatibility", "path", legacyPath)
	}
}

// fileExists checks if a file exists
func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// setGenericPort sets port for unknown providers
func setGenericPort(config *DataStoreConfig) {
	if portStr := os.Getenv("DATASTORE_PORT"); portStr != "" {
		if port, err := strconv.Atoi(portStr); err == nil {
			config.Connection.Port = port
		}
	}
}

// MaxConnections resolves the connection pool bound both providers apply: the
// maxConnections option when it is set (LoadDatastoreConfig fills it from
// DATASTORE_MAX_CONNECTIONS), otherwise DATASTORE_MAX_CONNECTIONS read
// directly, for the paths that build a client without a DataStoreConfig. Zero
// means unset, and the provider keeps its own default. A value that is not a
// positive integer is ignored with a warning.
func MaxConnections(options map[string]string) int {
	for _, raw := range []string{options["maxConnections"], os.Getenv("DATASTORE_MAX_CONNECTIONS")} {
		if raw == "" {
			continue
		}

		size, err := strconv.Atoi(raw)
		if err != nil || size <= 0 {
			slog.Warn("Ignoring invalid max connections value", "value", raw)

			continue
		}

		return size
	}

	return 0
}

// ConnMaxIdleTime resolves how long a pooled connection can stay idle before
// the PostgreSQL provider closes it. It takes the connMaxIdleTime option when
// it is set (LoadDatastoreConfig fills it from DATASTORE_CONN_MAX_IDLE_TIME),
// otherwise DATASTORE_CONN_MAX_IDLE_TIME read directly, for the paths that
// build a client without a DataStoreConfig. The value is a Go duration, and
// zero keeps idle connections open. It reports false when neither is set, so
// the provider keeps its own default. A value that is not a duration, or is
// negative, is ignored with a warning.
func ConnMaxIdleTime(options map[string]string) (time.Duration, bool) {
	for _, raw := range []string{options["connMaxIdleTime"], os.Getenv("DATASTORE_CONN_MAX_IDLE_TIME")} {
		if raw == "" {
			continue
		}

		idle, err := time.ParseDuration(raw)
		if err != nil || idle < 0 {
			slog.Warn("Ignoring invalid connection max idle time", "value", raw)

			continue
		}

		return idle, true
	}

	return 0, false
}

// loadOptionsFromEnv loads options from environment variables
func loadOptionsFromEnv(config *DataStoreConfig) {
	config.Options = make(map[string]string)

	if maxConns := os.Getenv("DATASTORE_MAX_CONNECTIONS"); maxConns != "" {
		config.Options["maxConnections"] = maxConns
	}

	for option, env := range map[string]string{
		"changelogRetention":         "DATASTORE_CHANGELOG_RETENTION",
		"changelogCleanupInterval":   "DATASTORE_CHANGELOG_CLEANUP_INTERVAL",
		"changelogCleanupBatchSize":  "DATASTORE_CHANGELOG_CLEANUP_BATCH_SIZE",
		"changelogCleanupMaxBatches": "DATASTORE_CHANGELOG_CLEANUP_MAX_BATCHES",

		"healthEventsRetention":         "DATASTORE_HEALTH_EVENTS_RETENTION",
		"healthEventsCleanupInterval":   "DATASTORE_HEALTH_EVENTS_CLEANUP_INTERVAL",
		"healthEventsCleanupBatchSize":  "DATASTORE_HEALTH_EVENTS_CLEANUP_BATCH_SIZE",
		"healthEventsCleanupMaxBatches": "DATASTORE_HEALTH_EVENTS_CLEANUP_MAX_BATCHES",
	} {
		if raw := os.Getenv(env); raw != "" {
			config.Options[option] = raw
		}
	}

	if maxIdle := os.Getenv("DATASTORE_MAX_IDLE_CONNECTIONS"); maxIdle != "" {
		config.Options["maxIdleConnections"] = maxIdle
	}

	if idleTime := os.Getenv("DATASTORE_CONN_MAX_IDLE_TIME"); idleTime != "" {
		config.Options["connMaxIdleTime"] = idleTime
	}
}

// loadConfigFromYAMLString loads configuration from YAML string
func loadConfigFromYAMLString(yamlConfigStr string) (*DataStoreConfig, error) {
	var config DataStoreConfig
	if err := yaml.Unmarshal([]byte(yamlConfigStr), &config); err != nil {
		return nil, fmt.Errorf("failed to parse datastore YAML config: %w", err)
	}

	return &config, nil
}

// loadDefaultConfig loads default MongoDB configuration for backward compatibility
func loadDefaultConfig() *DataStoreConfig {
	config := &DataStoreConfig{
		Provider: ProviderMongoDB,
		Connection: ConnectionConfig{
			Host:     getEnvWithDefault("MONGODB_URI", "mongodb://localhost:27017"),
			Database: getEnvWithDefault("MONGODB_DATABASE_NAME", "nvsentinel"),
		},
		Options: make(map[string]string),
	}

	// Apply MongoDB-specific defaults including TLS configuration
	setDefaultPorts(config)
	loadOptionsFromEnv(config)

	return config
}

// loadDatastoreConfigFromYAMLFile loads configuration from a YAML file
func loadDatastoreConfigFromYAMLFile(yamlPath string) (*DataStoreConfig, error) {
	// G703: yamlPath comes from the DATASTORE_YAML_PATH env var that the operator
	// sets on the pod, not from health-event or user input.
	data, err := os.ReadFile(filepath.Clean(yamlPath)) //nolint:gosec
	if err != nil {
		return nil, fmt.Errorf("failed to read datastore config file %s: %w", yamlPath, err)
	}

	var config DataStoreConfig
	if err := yaml.Unmarshal(data, &config); err != nil {
		return nil, fmt.Errorf("failed to parse datastore YAML config from file %s: %w", yamlPath, err)
	}

	return &config, nil
}

// getEnvWithDefault returns environment variable value or default
func getEnvWithDefault(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}

	return defaultValue
}

// getEnvIntWithDefault returns environment variable as int or default
func getEnvIntWithDefault(key string, defaultValue int) int {
	if valueStr := os.Getenv(key); valueStr != "" {
		if value, err := strconv.Atoi(valueStr); err == nil {
			return value
		}
	}

	return defaultValue
}
