// Copyright 2026 Supabase, Inc.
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

package migrator

import (
	"context"
	"strconv"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	migratorpb "github.com/multigres/multigres/go/pb/migrator"
	"github.com/multigres/multigres/go/test/endtoend/shardsetup"
	"github.com/multigres/multigres/go/test/utils"
)

// importCatalogRow is what the catalog holds for an import operation.
type importCatalogRow struct {
	kind, state, lastError, migrationID, source string
	rules                                       int
}

func readImportCatalog(t *testing.T, ctx context.Context, admin *pgx.Conn, operationID string) importCatalogRow {
	t.Helper()
	var row importCatalogRow
	require.NoError(t, admin.QueryRow(ctx, `SELECT kind, state, coalesce(last_error, ''),
		request->>'migration_id', request->>'name'
		FROM multigres.operation WHERE operation_id = $1::uuid`, operationID).
		Scan(&row.kind, &row.state, &row.lastError, &row.migrationID, &row.source))
	require.NoError(t, admin.QueryRow(ctx, `SELECT count(*) FROM multigres.routing_rule r
		JOIN multigres.tablegroup f ON f.tablegroup_id = r.from_tablegroup_id
		JOIN multigres.tablegroup tg ON tg.tablegroup_id = r.to_tablegroup_id
		JOIN multigres.shard s ON s.shard_id = r.to_shard_id
		WHERE r.operation_id = $1::uuid AND r.scope = 'tablegroup'
		  AND f.name = 'default' AND tg.name = $2 AND s.shard_name = '0-inf'`, operationID, testSourceTableGroup).
		Scan(&row.rules))
	return row
}

func routingVersion(t *testing.T, ctx context.Context, admin *pgx.Conn) int64 {
	t.Helper()
	var v int64
	require.NoError(t, admin.QueryRow(ctx, `SELECT routing_version FROM multigres.catalog_state`).Scan(&v))
	return v
}

// TestImportCatalogOperationAndRule checks the catalog side of an import: the
// migration, its import operation and the rule default/0-inf -> source/0-inf
// are created together, an import is refused what it cannot do yet, and
// DROP ... FORCE cancels the operation and removes the rule with the
// migration.
func TestImportCatalogOperationAndRule(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping Multigres Migrator e2e in short mode")
	}
	if !utils.HasPostgreSQLBinaries() {
		t.Skip("PostgreSQL client/server binaries not on PATH")
	}
	ctx := t.Context()

	setup, cleanup := shardsetup.NewIsolated(t, shardsetup.WithMultipoolerCount(2))
	defer cleanup()
	primary := setup.GetPrimary(t)
	shardsetup.WaitForManagerReady(t, primary.Multipooler)
	targetDB := waitForPrimaryDB(t, ctx, setup)

	srcPort := startStandaloneSource(t)
	seedSource(t, ctx, srcPort)

	mt, mtClose := migrationClient(t, primary)
	defer mtClose()
	admin := setup.ConnectPrimaryAdmin(t)

	source := createTestSource(t, ctx, setup, mt, sourceDSN(srcPort))

	t.Run("refusals create nothing", func(t *testing.T) {
		before := routingVersion(t, ctx, admin)
		for _, tt := range []struct {
			source string
			code   codes.Code
		}{
			{"nope", codes.NotFound},         // undefined_object
			{"default", codes.Unimplemented}, // a managed tablegroup: feature_not_supported
			{"", codes.Unknown},              // no source
		} {
			_, err := mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
				Migration: &migratorpb.MigrationRecord{
					Target: importTarget(targetDB), SourceTablegroup: tt.source, Objects: objs("public.orders"),
				},
			})
			require.Error(t, err, tt.source)
			require.Equal(t, tt.code, status.Code(err), "%s: %v", tt.source, err)
		}
		_, err := mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
			Migration: &migratorpb.MigrationRecord{Target: importTarget(targetDB), ConnectionName: "src", Objects: objs("public.orders")},
		})
		require.Equal(t, codes.InvalidArgument, status.Code(err), "connection_name is output only: %v", err)

		list, err := mt.ListMigrations(ctx, &migratorpb.ListMigrationsRequest{})
		require.NoError(t, err)
		require.Empty(t, list.GetIds())
		require.Equal(t, before, routingVersion(t, ctx, admin), "nothing was written to the catalog")
	})

	before := routingVersion(t, ctx, admin)
	createResp, err := mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
		Migration: &migratorpb.MigrationRecord{
			Name: "v2_in", Target: importTarget(targetDB), SourceTablegroup: source, Objects: sel("*"),
		},
	})
	require.NoError(t, err)
	mig := createResp.GetMigration()
	require.Equal(t, source, mig.GetSourceTablegroup())
	require.NotEmpty(t, mig.GetConnectionName(), "the connection that serves the source is reported")
	opID := mig.GetOperationId()
	require.NotEmpty(t, opID)

	require.Equal(t, importCatalogRow{
		kind: "import", state: "preparing", migrationID: strconv.FormatInt(mig.GetId(), 10), source: source, rules: 1,
	}, readImportCatalog(t, ctx, admin, opID), "the operation and its rule are created with the migration")
	require.Greater(t, routingVersion(t, ctx, admin), before, "the rule advanced the routing version")
	var stored string
	require.NoError(t, admin.QueryRow(ctx, `SELECT operation_id::text FROM multigres.migration WHERE migration_id = $1`, mig.GetId()).Scan(&stored))
	require.Equal(t, opID, stored, "the migration row names its operation")

	// An import does not switch or complete yet.
	_, err = mt.SetMigrationDirection(ctx, &migratorpb.SetMigrationDirectionRequest{
		Ref: nameRef("v2_in"), Direction: migratorpb.MigrationDirection_MIGRATION_DIRECTION_EXPORT,
	})
	require.Equal(t, codes.Unimplemented, status.Code(err), "%v", err)
	_, err = mt.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: nameRef("v2_in")})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	require.Equal(t, 1, readImportCatalog(t, ctx, admin, opID).rules, "a refused drop keeps the rule")

	// FORCE cancels it: the row, the rule and the operation go together.
	_, err = mt.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: nameRef("v2_in"), Force: true})
	require.NoError(t, err)
	_, err = mt.GetMigration(ctx, &migratorpb.GetMigrationRequest{Ref: nameRef("v2_in")})
	require.Equal(t, codes.NotFound, status.Code(err))
	got := readImportCatalog(t, ctx, admin, opID)
	require.Equal(t, "failed", got.state)
	require.Equal(t, 0, got.rules)
	require.NotEmpty(t, got.lastError)

	// The source can be imported again once the first import is cancelled.
	again, err := mt.CreateMigration(ctx, &migratorpb.CreateMigrationRequest{
		Migration: &migratorpb.MigrationRecord{Target: importTarget(targetDB), SourceTablegroup: source, Objects: sel("*")},
	})
	require.NoError(t, err)
	require.NotEqual(t, opID, again.GetMigration().GetOperationId())
	_, err = mt.DropMigration(ctx, &migratorpb.DropMigrationRequest{Ref: idRef(again.GetMigration().GetId()), Force: true})
	require.NoError(t, err)
}
