// Copyright 2026 Supabase, Inc.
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

package migration

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/multigres/multigres/go/common/mterrors"
	mtrpcpb "github.com/multigres/multigres/go/pb/mtrpc"
)

// A migration is an import from a foreign tablegroup: its row commits with the
// import's catalog operation and rule, and is removed with their cancellation.

func importParams() CreateParams {
	return CreateParams{
		SourceTableGroup: testSourceTableGroup, TargetDatabase: "app",
		TargetTableGroup: "default", TargetShard: "0-inf",
		Name: "v2_in", Tables: []string{"*"},
	}
}

func TestCreateMigration_CreatesTheImport(t *testing.T) {
	tc := newTestCoord(t)
	tc.src.resolved = []string{"public.orders"}

	p, err := tc.c.CreateMigration(context.Background(), importParams())
	require.NoError(t, err)

	m := tc.store.migs[p.ID]
	require.NotNil(t, m)
	assert.Equal(t, testSourceTableGroup, m.SourceTableGroup)
	assert.Equal(t, defaultConnID, m.ConnectionID, "the connection that serves the source tablegroup")
	require.NotEmpty(t, m.OperationID)
	assert.Equal(t, map[string]string{m.OperationID: testSourceTableGroup}, tc.catalog.created)
	assert.Equal(t, p.ID, tc.catalog.migrationIDs[m.OperationID], "the operation names its migration")
	assert.Equal(t, m.OperationID, p.OperationID)
	assert.Equal(t, testSourceTableGroup, p.SourceTableGroup)
	assert.Equal(t, "src", p.ConnectionName)
}

func TestCreateMigration_RefusedSourceCreatesNothing(t *testing.T) {
	refused := mterrors.WithCode(mterrors.NewPgError("ERROR", mterrors.PgSSFeatureNotSupported, "not a foreign tablegroup", ""), mtrpcpb.Code_UNIMPLEMENTED)

	t.Run("at resolution", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.catalog.resolveErr = refused
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		require.ErrorIs(t, err, refused, "the catalog's error, with its SQLSTATE, reaches the caller")
		assert.Empty(t, tc.store.migs)
		assert.Empty(t, tc.dialed, "the source is not validated")
	})
	t.Run("at the catalog write", func(t *testing.T) {
		tc := newTestCoord(t)
		tc.src.resolved = []string{"public.orders"}
		tc.catalog.createErr = refused
		_, err := tc.c.CreateMigration(context.Background(), importParams())
		require.ErrorIs(t, err, refused)
		assert.Empty(t, tc.store.migs, "no row without its operation")
		assert.Empty(t, tc.store.journalEvents(0))
	})
	t.Run("an unknown source", func(t *testing.T) {
		tc := newTestCoord(t)
		p := importParams()
		p.SourceTableGroup = "nope"
		_, err := tc.c.CreateMigration(context.Background(), p)
		require.ErrorContains(t, err, `tablegroup "nope" does not exist`)
		assert.Empty(t, tc.store.migs)
	})
}

func TestCreateMigration_TargetMustBeDefault(t *testing.T) {
	for name, mutate := range map[string]func(*CreateParams){
		"another tablegroup": func(p *CreateParams) { p.TargetTableGroup = "app" },
		"another shard":      func(p *CreateParams) { p.TargetShard = "0-80" },
		"no target":          func(p *CreateParams) { p.TargetTableGroup, p.TargetShard = "", "" },
	} {
		t.Run(name, func(t *testing.T) {
			tc := newTestCoord(t)
			p := importParams()
			mutate(&p)
			_, err := tc.c.CreateMigration(context.Background(), p)
			require.Error(t, err)
			assert.Equal(t, mtrpcpb.Code_UNIMPLEMENTED, mterrors.Code(err), "error: %v", err)
			var diag *mterrors.PgDiagnostic
			require.True(t, errors.As(err, &diag))
			assert.Equal(t, mterrors.PgSSFeatureNotSupported, diag.Code)
			assert.Empty(t, tc.catalog.created)
		})
	}
}

func TestCreateMigration_NeedsTheCatalog(t *testing.T) {
	tc := newTestCoord(t)
	tc.c.catalog = nil
	_, err := tc.c.CreateMigration(context.Background(), importParams())
	require.ErrorContains(t, err, "does not serve the catalog")
}

func TestDropMigration_ForceCancelsTheImport(t *testing.T) {
	tc := newTestCoord(t)
	tc.src.resolved = []string{"public.orders"}
	ctx := context.Background()
	p, err := tc.c.CreateMigration(ctx, importParams())
	require.NoError(t, err)
	opID := tc.store.migs[p.ID].OperationID

	_, err = tc.c.DropMigration(ctx, Ref{Name: "v2_in"}, DropOptions{Force: true})
	require.NoError(t, err)
	assert.Empty(t, tc.store.migs, "the row is gone")
	assert.Equal(t, []string{opID}, tc.catalog.cancelled)
	assert.Equal(t, []string{cancelledImportReason}, tc.catalog.reasons)
	assert.Empty(t, tc.catalog.created, "the operation and its rule went with it")
	assert.Contains(t, tc.store.journalEvents(p.ID), JournalEventDrop)
}

// A cancellation that fails keeps the row, so the drop can be retried: the
// teardown is idempotent, and so is cancelling a cancelled import.
func TestDropMigration_ForceKeepsTheRowWhenTheCancellationFails(t *testing.T) {
	tc := newTestCoord(t)
	tc.src.resolved = []string{"public.orders"}
	ctx := context.Background()
	p, err := tc.c.CreateMigration(ctx, importParams())
	require.NoError(t, err)

	tc.catalog.cancelErr = errors.New("catalog primary unavailable")
	_, err = tc.c.DropMigration(ctx, Ref{ID: p.ID}, DropOptions{Force: true})
	require.ErrorContains(t, err, "catalog primary unavailable")
	require.Contains(t, tc.store.migs, p.ID)

	tc.catalog.cancelErr = nil
	_, err = tc.c.DropMigration(ctx, Ref{ID: p.ID}, DropOptions{Force: true})
	require.NoError(t, err)
	assert.Empty(t, tc.store.migs)
}

// An import completes by switching first, which is not supported yet: a
// graceful drop and PHASE EXPORT are refused, and the migration is untouched.
func TestImport_CannotSwitchOrCompleteYet(t *testing.T) {
	tc := newTestCoord(t)
	tc.src.resolved = []string{"public.orders"}
	tc.tgt.status = &SubscriptionStatus{TotalRelations: 1, ReadyRelations: 1}
	ctx := context.Background()
	p, err := tc.c.CreateMigration(ctx, importParams())
	require.NoError(t, err)
	_, err = tc.c.SetMigrationDirection(ctx, Ref{ID: p.ID}, DirectionImport, ActivateOptions{})
	require.NoError(t, err, "copying is allowed")
	phase := tc.store.migs[p.ID].Phase

	_, err = tc.c.SetMigrationDirection(ctx, Ref{ID: p.ID}, DirectionExport, ActivateOptions{})
	require.Error(t, err)
	assert.Equal(t, mtrpcpb.Code_UNIMPLEMENTED, mterrors.Code(err), "error: %v", err)
	assert.Contains(t, err.Error(), "PHASE EXPORT")

	for name, opts := range map[string]DropOptions{"graceful": {}, "wait": {Wait: true}} {
		_, err = tc.c.DropMigration(ctx, Ref{ID: p.ID}, opts)
		require.Error(t, err, name)
		assert.Equal(t, mtrpcpb.Code_FAILED_PRECONDITION, mterrors.Code(err), "%s: %v", name, err)
		var diag *mterrors.PgDiagnostic
		require.True(t, errors.As(err, &diag), name)
		assert.Equal(t, mterrors.PgSSObjectNotInPrerequisiteState, diag.Code)
		assert.Contains(t, diag.Hint+diag.Detail, "FORCE")
	}
	assert.Equal(t, phase, tc.store.migs[p.ID].Phase, "nothing ran")
	assert.Empty(t, tc.catalog.cancelled)
}

// A migration with no catalog operation is dropped as before, without the
// catalog.
func TestDropMigration_WithoutAnOperation(t *testing.T) {
	tc := newTestCoord(t)
	tc.seed(&Migration{Phase: PhaseCreated})
	tc.c.catalog = nil
	_, err := tc.c.DropMigration(context.Background(), Ref{ID: testMigID}, DropOptions{Force: true})
	require.NoError(t, err)
	assert.Empty(t, tc.store.migs)
}
