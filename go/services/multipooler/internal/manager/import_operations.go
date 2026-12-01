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
	"fmt"

	"github.com/google/uuid"

	"github.com/multigres/multigres/go/common/constants"
	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
	"github.com/multigres/multigres/go/services/multipooler/internal/executor"
)

// ============================================================================
// Import operations (catalog shard only)
//
// An import serves a database from an external PostgreSQL, wrapped as a
// foreign tablegroup, until it switches to Multigres. Its catalog side is a
// multigres.operation row of kind import and, from its creation, the rule
// that sends the whole default tablegroup to the foreign tablegroup's one
// shard: default/0-inf -> source/0-inf. Until the gateway resolves tables,
// it plans every statement against the default tablegroup, so that rule
// sends every statement, including one that names no table, to the source.
//
// The migrator drives an import (see package migration). It creates the
// operation and the rule together with its own migration row, and cancels
// them together with the removal of that row, each in one catalog write: the
// migrator passes the write of its own rows in, so both sides commit or roll
// back together. They can, because the import's target is the default
// tablegroup, whose primary is the catalog primary: the migration rows and the
// catalog rows are in one database.
//
// The rule an import is created with, and its removal by a cancellation
// before the import ever switched, are written without fences (see
// unfencedImportChange). The switch itself, and anything after it, are not
// written here.
// ============================================================================

// importOperationRequest is the JSON stored in multigres.operation.request for
// an import. Like an operation of every kind, it names the tablegroup it acts
// on by catalog id, as tablegroup_id: for an import, that is the foreign
// tablegroup it reads from. So a second operation on the source, such as a
// second import from it, is refused while this one is unfinished (see
// selectOtherOperationsSQL).
type importOperationRequest struct {
	TableGroupID int64  `json:"tablegroup_id"`
	Name         string `json:"name"`
	// Target is the tablegroup the import moves the source's data into.
	Target string `json:"target"`
	// MigrationID is the id of the migrator's multigres.migration row that
	// drives the import. That row records the operation's id in turn.
	MigrationID int64 `json:"migration_id"`
}

// importSource is a foreign tablegroup an import may read from.
type importSource struct {
	tablegroupID   int64
	name           string
	connectionID   int64
	connectionName string
}

const (
	// selectImportSourceSQL reads a tablegroup by name ($1) with the
	// connection that serves it when it is foreign; both are NULL for a
	// managed tablegroup.
	selectImportSourceSQL = `SELECT t.tablegroup_id, t.state, c.connection_id, c.name
FROM multigres.tablegroup t
LEFT JOIN multigres.foreign_tablegroup f ON f.tablegroup_id = t.tablegroup_id
LEFT JOIN multigres.connections c ON c.connection_id = f.connection_id
WHERE t.name = $1`

	// selectImportSourceShardsSQL reads every shard of a tablegroup ($1).
	selectImportSourceShardsSQL = `SELECT shard_name, state FROM multigres.shard WHERE tablegroup_id = $1 ORDER BY shard_name`

	insertImportOperationSQL = `INSERT INTO multigres.operation (operation_id, kind, state, request)
VALUES ($1::uuid, $2, $3, $4::jsonb)`

	// selectImportOperationSQL locks an operation ($1) until the writing
	// transaction ends.
	selectImportOperationSQL = `SELECT kind, state FROM multigres.operation WHERE operation_id = $1::uuid FOR UPDATE`

	failImportOperationSQL = `UPDATE multigres.operation SET state = $2, last_error = $3, updated_at = now()
WHERE operation_id = $1::uuid`
)

// readImportSource reads the foreign tablegroup name for an import and checks
// that it can be one: it exists, it is foreign (it has a
// multigres.foreign_tablegroup row), it is active, and it has exactly one
// shard, 0-inf, which is active. The errors carry the SQLSTATE a SQL client
// sees: undefined_object for a missing tablegroup, feature_not_supported for a
// managed one (a migration from a managed tablegroup is not supported yet),
// and object_not_in_prerequisite_state for one that is not ready.
func readImportSource(ctx context.Context, tx executor.InternalTx, name string) (importSource, error) {
	result, err := tx.QueryArgs(ctx, selectImportSourceSQL, name)
	if err != nil {
		return importSource{}, mterrors.Wrap(err, "failed to read the migration source")
	}
	if len(result.Rows) == 0 {
		return importSource{}, mterrors.WithCode(mterrors.NewPgError("ERROR", mterrors.PgSSUndefinedObject,
			fmt.Sprintf("tablegroup %q does not exist", name), ""), mtrpcpb.Code_NOT_FOUND)
	}
	var src importSource
	var state string
	var connectionID *int64
	var connectionName *string
	if err := executor.ScanRow(result.Rows[0], &src.tablegroupID, &state, &connectionID, &connectionName); err != nil {
		return importSource{}, mterrors.Wrap(err, "failed to read the migration source")
	}
	src.name = name
	if connectionID == nil || connectionName == nil {
		return importSource{}, mterrors.WithCode(mterrors.NewPgError("ERROR", mterrors.PgSSFeatureNotSupported,
			fmt.Sprintf("migrating from tablegroup %q is not supported: it is not a foreign tablegroup", name),
			"A migration source must be a foreign tablegroup, created with CREATE FOREIGN TABLEGROUP ... CONNECTION."),
			mtrpcpb.Code_UNIMPLEMENTED)
	}
	src.connectionID, src.connectionName = *connectionID, *connectionName
	if state != tableGroupStateActive {
		return importSource{}, notReadyImportSource(fmt.Sprintf("foreign tablegroup %q is %s, not active", name, state))
	}

	result, err = tx.QueryArgs(ctx, selectImportSourceShardsSQL, src.tablegroupID)
	if err != nil {
		return importSource{}, mterrors.Wrap(err, "failed to read the migration source's shards")
	}
	if len(result.Rows) != 1 {
		return importSource{}, notReadyImportSource(fmt.Sprintf(
			"foreign tablegroup %q has %d shards, not the one shard %s", name, len(result.Rows), constants.DefaultShard))
	}
	var shard, shardState string
	if err := executor.ScanRow(result.Rows[0], &shard, &shardState); err != nil {
		return importSource{}, mterrors.Wrap(err, "failed to read the migration source's shards")
	}
	if shard != constants.DefaultShard {
		return importSource{}, notReadyImportSource(fmt.Sprintf(
			"foreign tablegroup %q has the shard %s, not %s", name, shard, constants.DefaultShard))
	}
	if shardState != tableGroupStateActive {
		return importSource{}, notReadyImportSource(fmt.Sprintf(
			"shard %s of foreign tablegroup %q is %s, not active", shard, name, shardState))
	}
	return src, nil
}

// notReadyImportSource is the error for a foreign tablegroup that cannot be
// imported from yet, or no longer can.
func notReadyImportSource(message string) error {
	return mterrors.WithCode(mterrors.NewPgError("ERROR", mterrors.PgSSObjectNotInPrerequisiteState, message, ""),
		mtrpcpb.Code_FAILED_PRECONDITION)
}

// ResolveImportSource returns the name of the connection that serves the
// foreign tablegroup source, checking that an import can read from it (see
// readImportSource). It reads the catalog and writes nothing. Only the catalog
// primary answers, so the answer is never older than a write the caller made.
func (pm *MultipoolerManager) ResolveImportSource(ctx context.Context, source string) (string, error) {
	if err := pm.checkCatalogShard(); err != nil {
		return "", err
	}
	if err := pm.checkCatalogPrimary(ctx); err != nil {
		return "", mterrors.WithCode(err, mtrpcpb.Code_UNAVAILABLE)
	}
	qs, err := pm.catalogQueryService()
	if err != nil {
		return "", err
	}
	execCtx, cancel := context.WithTimeout(ctx, tableGroupOpTimeout)
	defer cancel()
	tx, err := qs.BeginAdmin(execCtx)
	if err != nil {
		return "", mterrors.Wrap(err, "failed to begin catalog transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()
	src, err := readImportSource(execCtx, tx, source)
	if err != nil {
		return "", err
	}
	return src.connectionName, nil
}

// importCreation is a request to create an import operation.
type importCreation struct {
	operationID string
	// source is the foreign tablegroup the import reads from.
	source string
	// connectionID is the connection the caller resolved the source to. The
	// write fails if the source is no longer served by it.
	connectionID int64
	// migrationID is the migrator's migration row that drives the import.
	migrationID int64
}

// CreateImport creates, in one catalog write, the import operation
// operationID of the foreign tablegroup source into the default tablegroup,
// the rule default/0-inf -> source/0-inf that serves the whole database from
// the source, and whatever write writes in the same transaction: the
// migrator's own record of the import. Nothing is created unless all of it
// commits.
//
// connectionID is the connection the caller resolved source to (see
// ResolveImportSource); the write fails if source is no longer an import
// source served by it. The rule is validated like any other (see
// planRoutingRuleChange), without fences (see unfencedImportChange): among
// other things, it is refused while the default tablegroup has registered
// tables, or while another unfinished operation acts on either tablegroup.
func (pm *MultipoolerManager) CreateImport(ctx context.Context, operationID, source string, connectionID, migrationID int64, write func(context.Context, executor.InternalTx) error) error {
	creation := importCreation{operationID: operationID, source: source, connectionID: connectionID, migrationID: migrationID}
	versions, err := pm.writeCatalog(ctx, func(ctx context.Context, tx executor.InternalTx, current catalogVersions, next int64) (catalogChange, error) {
		change, err := createImportOperation(ctx, tx, current, next, creation)
		if err != nil {
			return catalogNoSnapshotChange, err
		}
		if err := write(ctx, tx); err != nil {
			return catalogNoSnapshotChange, err
		}
		return change, nil
	})
	if err != nil {
		return err
	}
	pm.logger.InfoContext(ctx, "import created",
		"operation_id", operationID, "source", source, "migration_id", migrationID,
		"routing_version", versions.routingVersion)
	return nil
}

// createImportOperation is the catalog part of CreateImport, in tx.
func createImportOperation(ctx context.Context, tx executor.InternalTx, current catalogVersions, next int64, c importCreation) (catalogChange, error) {
	if _, err := uuid.Parse(c.operationID); err != nil {
		return catalogNoSnapshotChange, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "invalid operation id %q: %v", c.operationID, err)
	}
	operationID := canonicalOperationID(c.operationID)

	src, err := readImportSource(ctx, tx, c.source)
	if err != nil {
		return catalogNoSnapshotChange, err
	}
	if src.connectionID != c.connectionID {
		return catalogNoSnapshotChange, notReadyImportSource(fmt.Sprintf(
			"foreign tablegroup %q is now served by connection %q, not the one the migration resolved it to", c.source, src.connectionName))
	}

	request, err := json.Marshal(importOperationRequest{
		TableGroupID: src.tablegroupID,
		Name:         src.name,
		Target:       constants.DefaultTableGroup,
		MigrationID:  c.migrationID,
	})
	if err != nil {
		return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to encode import request")
	}
	if _, err := tx.QueryArgs(ctx, insertImportOperationSQL,
		operationID, importOperationKind, importStatePreparing, string(request)); err != nil {
		return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to create import operation")
	}

	// The rule is validated against the catalog this transaction sees, the
	// new operation included.
	change, err := applyRoutingRuleChange(ctx, tx, current, next, routingRuleChange{
		operationID: operationID,
		rules: []shardRuleSpec{{
			fromTablegroup: constants.DefaultTableGroup,
			toTablegroup:   src.name,
			toShard:        constants.DefaultShard,
		}},
		expectedRoutingVersion: current.routingVersion,
		unswitchedImport:       true,
	})
	if err != nil {
		return catalogNoSnapshotChange, err
	}
	if change == catalogNoSnapshotChange {
		// A new operation has no rules, so the rule is always written.
		return catalogNoSnapshotChange, mterrors.Errorf(mtrpcpb.Code_INTERNAL,
			"the rule of new import operation %s was already in effect", operationID)
	}
	return change, nil
}

// CancelImport cancels the import operation operationID, in one catalog
// write: it deletes the operation's rules and fences, moves it to failed with
// reason as its last error, and runs write in the same transaction (the
// migrator's removal of its own record of the import).
//
// An import that has never switched has its rule removed without fences (see
// unfencedImportChange). One that has switched needs its fences in place to
// change its rules, like any other operation. Cancelling an import already
// failed changes nothing in the catalog and still runs write, so a retry of a
// cancellation whose caller failed after this committed completes; one that
// is done is refused.
func (pm *MultipoolerManager) CancelImport(ctx context.Context, operationID, reason string, write func(context.Context, executor.InternalTx) error) error {
	versions, err := pm.writeCatalog(ctx, func(ctx context.Context, tx executor.InternalTx, current catalogVersions, next int64) (catalogChange, error) {
		change, err := cancelImportOperation(ctx, tx, current, next, operationID, reason)
		if err != nil {
			return catalogNoSnapshotChange, err
		}
		if err := write(ctx, tx); err != nil {
			return catalogNoSnapshotChange, err
		}
		return change, nil
	})
	if err != nil {
		return err
	}
	pm.logger.InfoContext(ctx, "import cancelled",
		"operation_id", operationID, "routing_version", versions.routingVersion)
	return nil
}

// cancelImportOperation is the catalog part of CancelImport, in tx.
func cancelImportOperation(ctx context.Context, tx executor.InternalTx, current catalogVersions, next int64, operationID, reason string) (catalogChange, error) {
	if _, err := uuid.Parse(operationID); err != nil {
		return catalogNoSnapshotChange, mterrors.Errorf(mtrpcpb.Code_INVALID_ARGUMENT, "invalid operation id %q: %v", operationID, err)
	}
	operationID = canonicalOperationID(operationID)

	result, err := tx.QueryArgs(ctx, selectImportOperationSQL, operationID)
	if err != nil {
		return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to read operation")
	}
	if len(result.Rows) == 0 {
		return catalogNoSnapshotChange, mterrors.Errorf(mtrpcpb.Code_NOT_FOUND, "operation %s does not exist", operationID)
	}
	var kind, state string
	if err := executor.ScanRow(result.Rows[0], &kind, &state); err != nil {
		return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to read operation")
	}
	switch {
	case kind != importOperationKind:
		return catalogNoSnapshotChange, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"operation %s is a %s, not an import", operationID, kind)
	case state == opStateFailed:
		// Already cancelled: finishing it deleted its rules and fences.
		return catalogNoSnapshotChange, nil
	case state == opStateDone:
		return catalogNoSnapshotChange, mterrors.Errorf(mtrpcpb.Code_FAILED_PRECONDITION,
			"import %s is done and can no longer be cancelled", operationID)
	}

	change, err := applyRoutingRuleChange(ctx, tx, current, next, routingRuleChange{
		operationID:            operationID,
		expectedRoutingVersion: current.routingVersion,
		unswitchedImport:       true,
	})
	if err != nil {
		return catalogNoSnapshotChange, err
	}
	// A finished operation holds no fence. The fences are in the snapshot,
	// so the write is a routing change even when the operation had no rules.
	if err := deleteOperationFences(ctx, tx, operationID); err != nil {
		return catalogNoSnapshotChange, err
	}
	if _, err := tx.QueryArgs(ctx, failImportOperationSQL, operationID, opStateFailed, reason); err != nil {
		return catalogNoSnapshotChange, mterrors.Wrap(err, "failed to finish import operation")
	}
	if change == catalogNoSnapshotChange {
		change = catalogRoutingChange
	}
	return change, nil
}
