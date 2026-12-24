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
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestAnalyzerHistoryIndexes_SchemaFile_HasTheSameDefinitions checks that docs/postgresql-schema.sql, which new
// databases run, defines each analyzer index as the analyzer builds it.
func TestAnalyzerHistoryIndexes_SchemaFile_HasTheSameDefinitions(t *testing.T) {
	schema, err := os.ReadFile("../../../../../docs/postgresql-schema.sql")
	require.NoError(t, err)

	statements := regexp.MustCompile(`(?s)CREATE INDEX IF NOT EXISTS idx_health_events_analyzer_\w+ ON health_events \(.*?\n\);`).
		FindAllString(string(schema), -1)
	require.Len(t, statements, len(analyzerHistoryIndexes))

	space := regexp.MustCompile(`\s+`)
	normalize := func(s string) string {
		s = strings.TrimSuffix(strings.Replace(s, " CONCURRENTLY", "", 1), ";")
		s = space.ReplaceAllString(s, " ")

		return strings.NewReplacer("( ", "(", " )", ")").Replace(s)
	}

	for i, index := range analyzerHistoryIndexes {
		assert.Equal(t, normalize(index.create), normalize(statements[i]), index.name)
	}
}
