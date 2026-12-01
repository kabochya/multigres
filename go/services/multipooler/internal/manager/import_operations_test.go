// Copyright 2026 Supabase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package manager

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	"github.com/multigres/multigres/go/common/sqltypes"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor/mock"
)

// testImportConnectionID is the connection that serves srctg in the import
// tests.
const testImportConnectionID = int64(40)

// importSourceResults returns the import source reads of srctg (catalog id 2)
// as an active foreign tablegroup served by connection 40, with its one active
// shard 0-inf, merged into the routing catalog reads. The routing catalog has
// no fences: an import that has not switched writes its rule without them.
func importSourceResults(rules ...[]any) map[string]*sqltypes.Result {
	results := routingCatalogResults(rules...)
	results[selectFencesSQL] = fenceResult()
	results[selectImportSourceSQL] = mock.MakeQueryResult([]string{"tablegroup_id", "state", "connection_id", "name"},
		[][]any{{2, "active", testImportConnectionID, "v2conn"}})
	results[selectImportSourceShardsSQL] = mock.MakeQueryResult([]string{"shard_name", "state"},
		[][]any{{"0-inf", "active"}})
	return results
}

func testImportCreation() importCreation {
	return importCreation{operationID: importOp, source: "srctg", connectionID: testImportConnectionID, migrationID: 77}
}

func TestCreateImportOperation(t *testing.T) {
	tx := &fakeRoutingTx{results: importSourceResults()}
	change, err := createImportOperation(context.Background(), tx, testRoutingCurrent, testRoutingNext, testImportCreation())
	require.NoError(t, err)
	assert.Equal(t, catalogRoutingChange, change)

	var writes []fakeRoutingCall
	for _, c := range tx.writes() {
		if c.sql != selectImportSourceSQL && c.sql != selectImportSourceShardsSQL {
			writes = append(writes, c)
		}
	}
	require.Len(t, writes, 3)
	assert.Equal(t, insertImportOperationSQL, writes[0].sql)
	assert.Equal(t, []any{importOp, importOperationKind, importStatePreparing}, writes[0].args[:3])
	var request importOperationRequest
	require.NoError(t, json.Unmarshal([]byte(writes[0].args[3].(string)), &request))
	assert.Equal(t, importOperationRequest{TableGroupID: 2, Name: "srctg", Target: "default", MigrationID: 77}, request,
		"the operation acts on the source and names the migration that drives it")

	var nilID *int64
	shardID := int64(2)
	assert.Equal(t, fakeRoutingCall{sql: deleteOperationRulesSQL, args: []any{importOp}}, writes[1])
	assert.Equal(t, fakeRoutingCall{
		sql:  insertRoutingRuleSQL,
		args: []any{importOp, routingScopeTablegroup, int64(1), nilID, int64(2), &shardID, nilID, testRoutingNext},
	}, writes[2], "default/0-inf -> srctg/0-inf, without fences")
}

func TestCreateImportOperation_CanonicalOperationID(t *testing.T) {
	tx := &fakeRoutingTx{results: importSourceResults()}
	c := testImportCreation()
	c.operationID = "urn:uuid:" + importOp
	_, err := createImportOperation(context.Background(), tx, testRoutingCurrent, testRoutingNext, c)
	require.NoError(t, err)
	for _, w := range tx.writes() {
		if w.sql == insertImportOperationSQL || w.sql == insertRoutingRuleSQL {
			assert.Equal(t, importOp, w.args[0])
		}
	}
}

func TestCreateImportOperation_Refused(t *testing.T) {
	sourceRow := func(rows ...[]any) *sqltypes.Result {
		return mock.MakeQueryResult([]string{"tablegroup_id", "state", "connection_id", "name"}, rows)
	}
	shardRows := func(rows ...[]any) *sqltypes.Result {
		return mock.MakeQueryResult([]string{"shard_name", "state"}, rows)
	}
	tests := []struct {
		name     string
		mutate   func(map[string]*sqltypes.Result, *importCreation)
		code     mtrpcpb.Code
		sqlstate string
		contains string
	}{
		{
			name:     "missing source",
			mutate:   func(r map[string]*sqltypes.Result, _ *importCreation) { r[selectImportSourceSQL] = sourceRow() },
			code:     mtrpcpb.Code_NOT_FOUND,
			sqlstate: mterrors.PgSSUndefinedObject,
			contains: `tablegroup "srctg" does not exist`,
		},
		{
			name: "managed source",
			mutate: func(r map[string]*sqltypes.Result, _ *importCreation) {
				r[selectImportSourceSQL] = sourceRow([]any{2, "active", nil, nil})
			},
			code:     mtrpcpb.Code_UNIMPLEMENTED,
			sqlstate: mterrors.PgSSFeatureNotSupported,
			contains: "not a foreign tablegroup",
		},
		{
			name: "source still being created",
			mutate: func(r map[string]*sqltypes.Result, _ *importCreation) {
				r[selectImportSourceSQL] = sourceRow([]any{2, "creating", testImportConnectionID, "v2conn"})
			},
			code:     mtrpcpb.Code_FAILED_PRECONDITION,
			sqlstate: mterrors.PgSSObjectNotInPrerequisiteState,
			contains: "is creating, not active",
		},
		{
			name: "source with two shards",
			mutate: func(r map[string]*sqltypes.Result, _ *importCreation) {
				r[selectImportSourceShardsSQL] = shardRows([]any{"0-80", "active"}, []any{"80-inf", "active"})
			},
			code:     mtrpcpb.Code_FAILED_PRECONDITION,
			sqlstate: mterrors.PgSSObjectNotInPrerequisiteState,
			contains: "has 2 shards",
		},
		{
			name: "source shard not 0-inf",
			mutate: func(r map[string]*sqltypes.Result, _ *importCreation) {
				r[selectImportSourceShardsSQL] = shardRows([]any{"0-80", "active"})
			},
			code:     mtrpcpb.Code_FAILED_PRECONDITION,
			sqlstate: mterrors.PgSSObjectNotInPrerequisiteState,
			contains: "has the shard 0-80",
		},
		{
			name: "source shard not active",
			mutate: func(r map[string]*sqltypes.Result, _ *importCreation) {
				r[selectImportSourceShardsSQL] = shardRows([]any{"0-inf", "preparing"})
			},
			code:     mtrpcpb.Code_FAILED_PRECONDITION,
			sqlstate: mterrors.PgSSObjectNotInPrerequisiteState,
			contains: "is preparing, not active",
		},
		{
			name:     "source rebound to another connection",
			mutate:   func(_ map[string]*sqltypes.Result, c *importCreation) { c.connectionID = 41 },
			code:     mtrpcpb.Code_FAILED_PRECONDITION,
			sqlstate: mterrors.PgSSObjectNotInPrerequisiteState,
			contains: `now served by connection "v2conn"`,
		},
		{
			name:     "operation id not a uuid",
			mutate:   func(_ map[string]*sqltypes.Result, c *importCreation) { c.operationID = "nope" },
			code:     mtrpcpb.Code_INVALID_ARGUMENT,
			contains: "invalid operation id",
		},
		{
			name: "default has registered tables",
			mutate: func(r map[string]*sqltypes.Result, _ *importCreation) {
				r[countDefaultTablesSQL] = mock.MakeQueryResult([]string{"count"}, [][]any{{3}})
			},
			code:     mtrpcpb.Code_FAILED_PRECONDITION,
			contains: "has 3 registered tables",
		},
		{
			name: "another operation acts on the source",
			mutate: func(r map[string]*sqltypes.Result, _ *importCreation) {
				r[selectOtherOperationsSQL] = mock.MakeQueryResult([]string{"operation_id", "tablegroup_id"}, [][]any{{otherOp, 2}})
			},
			code:     mtrpcpb.Code_FAILED_PRECONDITION,
			contains: "is the subject of operation " + otherOp,
		},
		{
			name: "default already routed by another import",
			mutate: func(r map[string]*sqltypes.Result, _ *importCreation) {
				r[selectRoutingRulesSQL] = mock.MakeQueryResult([]string{
					"rule_id", "operation_id", "scope", "from_tablegroup_id", "from_table_id",
					"to_tablegroup_id", "to_shard_id", "to_shard_key_id", "created_version",
				}, [][]any{{7, otherOp, routingScopeTablegroup, 1, nil, 3, 11, nil, 4}, {8, otherOp, routingScopeTablegroup, 1, nil, 3, 12, nil, 4}})
			},
			code:     mtrpcpb.Code_FAILED_PRECONDITION,
			contains: "overlap on tablegroup",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			results := importSourceResults()
			c := testImportCreation()
			tt.mutate(results, &c)
			tx := &fakeRoutingTx{results: results}
			_, err := createImportOperation(context.Background(), tx, testRoutingCurrent, testRoutingNext, c)
			require.Error(t, err)
			assert.Equal(t, tt.code, mterrors.Code(err), "error: %v", err)
			assert.Contains(t, err.Error(), tt.contains)
			if tt.sqlstate != "" {
				var diag *mterrors.PgDiagnostic
				require.True(t, errors.As(err, &diag), "error carries a SQLSTATE: %v", err)
				assert.Equal(t, tt.sqlstate, diag.Code)
			}
			for _, w := range tx.writes() {
				assert.NotEqual(t, insertRoutingRuleSQL, w.sql, "no rule is written")
			}
		})
	}
}

// cancelResults returns the reads of a cancellation of importOp, in state,
// with its rule default/0-inf -> srctg/0-inf and no fences.
func cancelResults(kind, state string) map[string]*sqltypes.Result {
	results := routingCatalogResults([]any{7, importOp, routingScopeTablegroup, 1, nil, 2, 2, nil, 5})
	results[selectFencesSQL] = fenceResult()
	results[selectOperationSQL] = mock.MakeQueryResult([]string{"kind", "state"}, [][]any{{kind, state}})
	results[selectImportOperationSQL] = mock.MakeQueryResult([]string{"kind", "state"}, [][]any{{kind, state}})
	return results
}

func TestCancelImportOperation(t *testing.T) {
	tx := &fakeRoutingTx{results: cancelResults(importOperationKind, importStatePreparing)}
	change, err := cancelImportOperation(context.Background(), tx, testRoutingCurrent, testRoutingNext, importOp, "cancelled by DROP MIGRATION FORCE")
	require.NoError(t, err)
	assert.Equal(t, catalogRoutingChange, change)

	var writes []fakeRoutingCall
	for _, c := range tx.writes() {
		if c.sql != selectImportOperationSQL {
			writes = append(writes, c)
		}
	}
	assert.Equal(t, []fakeRoutingCall{
		{sql: deleteOperationRulesSQL, args: []any{importOp}},
		{sql: deleteOperationFencesSQL, args: []any{importOp}},
		{sql: failImportOperationSQL, args: []any{importOp, opStateFailed, "cancelled by DROP MIGRATION FORCE"}},
	}, writes, "the rule goes without fences, and the operation ends failed")
}

func TestCancelImportOperation_States(t *testing.T) {
	tests := []struct {
		name     string
		kind     string
		state    string
		missing  bool
		code     mtrpcpb.Code
		contains string
		writes   bool
	}{
		{name: "already cancelled", kind: importOperationKind, state: opStateFailed},
		{name: "done", kind: importOperationKind, state: opStateDone, code: mtrpcpb.Code_FAILED_PRECONDITION, contains: "is done"},
		{name: "not an import", kind: operationKindCreateTableGroup, state: operationStateCreating, code: mtrpcpb.Code_FAILED_PRECONDITION, contains: "not an import"},
		{name: "switched, without fences", kind: importOperationKind, state: "switched", code: mtrpcpb.Code_FAILED_PRECONDITION, contains: "is not fenced"},
		{name: "missing", missing: true, code: mtrpcpb.Code_NOT_FOUND, contains: "does not exist"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			results := cancelResults(tt.kind, tt.state)
			if tt.missing {
				results[selectImportOperationSQL] = mock.MakeQueryResult([]string{"kind", "state"}, nil)
			}
			tx := &fakeRoutingTx{results: results}
			change, err := cancelImportOperation(context.Background(), tx, testRoutingCurrent, testRoutingNext, importOp, "x")
			if tt.code == mtrpcpb.Code_OK {
				require.NoError(t, err)
				assert.Equal(t, catalogNoSnapshotChange, change)
			} else {
				require.Error(t, err)
				assert.Equal(t, tt.code, mterrors.Code(err), "error: %v", err)
				assert.Contains(t, err.Error(), tt.contains)
			}
			for _, w := range tx.writes() {
				assert.Contains(t, []string{selectImportOperationSQL}, w.sql, "nothing is written")
			}
		})
	}
}

// CreateImport and CancelImport run the caller's write inside the catalog
// write: it commits with the operation, and its failure rolls the operation
// back.
func TestCreateImport_RunsTheCallersWriteInTheCatalogWrite(t *testing.T) {
	expectImport := func(env *tableGroupTestEnv) {
		env.expectCatalogWrite(importSourceResults())
		env.expect("^"+regexp.QuoteMeta(insertImportOperationSQL)+"$", nil, nil)
		env.expect("SET routing_version = routing_version \\+ 1 RETURNING", []string{"routing_version", "plan_epoch"}, [][]any{{int64(6), int64(2)}})
	}

	t.Run("commits together", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		expectImport(env)
		var ran bool
		err := env.pm.CreateImport(t.Context(), importOp, "srctg", testImportConnectionID, 77, func(ctx context.Context, tx executor.InternalTx) error {
			ran = true
			assert.NotEmpty(t, env.queriesMatching("INSERT INTO multigres.routing_rule"), "the rule is written first")
			return nil
		})
		require.NoError(t, err)
		assert.True(t, ran)
		assert.Equal(t, "COMMIT", env.queries[len(env.queries)-1])
	})
	t.Run("the caller's failure rolls back", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		expectImport(env)
		err := env.pm.CreateImport(t.Context(), importOp, "srctg", testImportConnectionID, 77, func(context.Context, executor.InternalTx) error {
			return errors.New("insert migration failed")
		})
		require.ErrorContains(t, err, "insert migration failed")
		assert.Empty(t, env.queriesMatching("COMMIT"))
		assert.Empty(t, env.queriesMatching("UPDATE multigres.catalog_state"))
	})
	t.Run("a refused import never runs the caller's write", func(t *testing.T) {
		env := newCatalogTestEnv(t)
		results := importSourceResults()
		results[selectImportSourceSQL] = mock.MakeQueryResult([]string{"tablegroup_id", "state", "connection_id", "name"}, nil)
		env.expectCatalogWrite(results)
		err := env.pm.CreateImport(t.Context(), importOp, "srctg", testImportConnectionID, 77, func(context.Context, executor.InternalTx) error {
			t.Fatal("the caller's write ran")
			return nil
		})
		require.Error(t, err)
		assert.Empty(t, env.queriesMatching("COMMIT"))
	})
}

func TestCancelImport_RunsTheCallersWriteInTheCatalogWrite(t *testing.T) {
	env := newCatalogTestEnv(t)
	env.expectCatalogWrite(cancelResults(importOperationKind, importStatePreparing))
	env.expect("^"+regexp.QuoteMeta(deleteOperationFencesSQL)+"$", nil, nil)
	env.expect("^"+regexp.QuoteMeta(failImportOperationSQL)+"$", nil, nil)
	env.expect("SET routing_version = routing_version \\+ 1 RETURNING", []string{"routing_version", "plan_epoch"}, [][]any{{int64(6), int64(2)}})

	var ran bool
	err := env.pm.CancelImport(t.Context(), importOp, "cancelled", func(context.Context, executor.InternalTx) error {
		ran = true
		assert.NotEmpty(t, env.queriesMatching("UPDATE multigres.operation SET state"), "the operation is finished first")
		return nil
	})
	require.NoError(t, err)
	assert.True(t, ran)
	assert.Equal(t, "COMMIT", env.queries[len(env.queries)-1])
}
