// Copyright (c) 2025, NVIDIA CORPORATION.  All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package config

type Config struct {
	Policies []Policy `toml:"policies"`
}

type Policy struct {
	Name      string        `toml:"name"`
	Enabled   bool          `toml:"enabled"`
	Resource  ResourceSpec  `toml:"resource"`
	Predicate PredicateSpec `toml:"predicate"`
	// RecoveryPredicate, when set, gates the healthy transition of a matched
	// resource: once Predicate stops matching, the resource is reported healthy
	// only when this expression also evaluates to true. Until then the match is
	// kept. When unset, the resource is reported healthy as soon as Predicate
	// stops matching.
	RecoveryPredicate *PredicateSpec   `toml:"recoveryPredicate,omitempty"`
	NodeAssociation   *AssociationSpec `toml:"nodeAssociation,omitempty"`
	HealthEvent       HealthEventSpec  `toml:"healthEvent"`
}

type ResourceSpec struct {
	Group     string `toml:"group"`
	Version   string `toml:"version"`
	Kind      string `toml:"kind"`
	Namespace string `toml:"namespace,omitempty"`
}

type PredicateSpec struct {
	Expression string `toml:"expression"`
}

type AssociationSpec struct {
	Expression string `toml:"expression"`
}

type HealthEventSpec struct {
	ComponentClass    string `toml:"componentClass"`
	IsFatal           bool   `toml:"isFatal"`
	Message           string `toml:"message"`
	RecommendedAction string `toml:"recommendedAction"`
	// CustomRecommendedAction is required when RecommendedAction is "CUSTOM" (ADR-036).
	// It identifies the action key in fault-remediation's remediationActions config,
	// which determines which CR is created (e.g. an ExternalRemediationRequest).
	CustomRecommendedAction string                  `toml:"customRecommendedAction,omitempty"`
	ErrorCode               []string                `toml:"errorCode"`
	QuarantineOverrides     *BehaviourOverridesSpec `toml:"quarantineOverrides,omitempty"`
	DrainOverrides          *BehaviourOverridesSpec `toml:"drainOverrides,omitempty"`
	// override the processing strategy for the policy
	ProcessingStrategy string `toml:"processingStrategy"`
}

type BehaviourOverridesSpec struct {
	Force bool `toml:"force"`
	Skip  bool `toml:"skip"`
}

func (r *ResourceSpec) GVK() string {
	if r.Group == "" {
		return r.Version + "/" + r.Kind
	}

	return r.Group + "/" + r.Version + "/" + r.Kind
}

func (r *ResourceSpec) MatchesNamespace(namespace string) bool {
	return r.Namespace == "" || r.Namespace == namespace
}

// ResourceInfo contains the metadata needed to identify a resource in health events.
// This is used to populate the entitiesImpacted field, which allows fault-quarantine
// to track each resource individually. The full GVK (Group, Version, Kind) is included
// to uniquely identify resource types, as the same Kind can exist in different API groups.
type ResourceInfo struct {
	Group     string
	Version   string
	Kind      string
	Namespace string
	Name      string

	// TargetNodeUID pins a reassignment or its recovery to one Node instance.
	TargetNodeUID string
}

// GVK returns a string representation of the Group/Version/Kind.
func (r *ResourceInfo) GVK() string {
	if r.Group == "" {
		return r.Version + "/" + r.Kind
	}

	return r.Group + "/" + r.Version + "/" + r.Kind
}
