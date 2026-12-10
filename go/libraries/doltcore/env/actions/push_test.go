// Copyright 2026 Dolthub, Inc.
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

package actions_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/dtestutils"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/doltcore/env/actions"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/datas/pull"
	"github.com/dolthub/dolt/go/store/nbs"
)

// assertWorkingSetStore makes pushes check and update the working set, as pushes to a remotesapi
// endpoint do.
type assertWorkingSetStore struct {
	*nbs.NomsBlockStore
}

func (assertWorkingSetStore) PushConcurrencyControl() chunks.PushConcurrencyControl {
	return chunks.PushConcurrencyControl_AssertWorkingSet
}

var mainRef = ref.NewBranchRef("main")

// pushTestRemote is a remote whose main branch has a commit with table t and an ignore pattern for
// ignored_*, and whose working set adds ignored_t. pushedCommit is a child of main to push to it.
type pushTestRemote struct {
	dEnv         *env.DoltEnv
	ddb          *doltdb.DoltDB
	pushedCommit *doltdb.Commit
}

// newPushTestRemote builds a pushTestRemote. |pushedSql| makes the changes of pushedCommit.
func newPushTestRemote(t *testing.T, pushedSql string) pushTestRemote {
	ctx := context.Background()
	dEnv := dtestutils.CreateTestEnv()
	t.Cleanup(func() { dEnv.DoltDB(ctx).Close() })
	cs := datas.ChunkStoreFromDatabase(doltdb.ExposeDatabaseFromDoltDB(dEnv.DoltDB(ctx)))
	nbsStore, ok := cs.(*nbs.NomsBlockStore)
	require.True(t, ok, "unexpected chunk store %T", cs)
	ddb, err := doltdb.DoltDBFromCS(assertWorkingSetStore{nbsStore}, "remote")
	require.NoError(t, err)

	baseRoot, err := sqle.ExecuteSql(ctx, dEnv, "create table t (id int primary key);\n"+
		"insert into dolt_ignore values ('ignored_*', true);")
	require.NoError(t, err)
	_, baseRootHash, err := ddb.WriteRootValue(ctx, baseRoot)
	require.NoError(t, err)
	meta, err := datas.NewCommitMeta("test", "test@test.com", "base")
	require.NoError(t, err)
	baseCommit, err := ddb.Commit(ctx, baseRootHash, mainRef, meta)
	require.NoError(t, err)

	pushedRoot, err := sqle.ExecuteSql(ctx, dEnv, pushedSql)
	require.NoError(t, err)
	_, pushedRootHash, err := ddb.WriteRootValue(ctx, pushedRoot)
	require.NoError(t, err)
	meta, err = datas.NewCommitMeta("test", "test@test.com", "pushed")
	require.NoError(t, err)
	pushedCommit, err := ddb.CommitDanglingWithParentCommits(ctx, pushedRootHash, []*doltdb.Commit{baseCommit}, meta)
	require.NoError(t, err)

	setWorkingSet(t, ddb, baseRoot, baseRoot)
	_, err = sqle.ExecuteSql(ctx, dEnv, "create table ignored_t (id int primary key);\n"+
		"insert into ignored_t values (1);")
	require.NoError(t, err)

	return pushTestRemote{dEnv: dEnv, ddb: ddb, pushedCommit: pushedCommit}
}

func setWorkingSet(t *testing.T, ddb *doltdb.DoltDB, working, staged doltdb.RootValue) {
	ctx := context.Background()
	wsRef, err := ref.WorkingSetRefForHead(mainRef)
	require.NoError(t, err)
	ws, err := ddb.ResolveWorkingSet(ctx, wsRef)
	require.NoError(t, err)
	prevHash, err := ws.HashOf()
	require.NoError(t, err)
	err = ddb.UpdateWorkingSet(ctx, wsRef, ws.WithWorkingRoot(working).WithStagedRoot(staged), prevHash, doltdb.TodoWorkingSetMeta(), nil)
	require.NoError(t, err)
}

func (r pushTestRemote) push(t *testing.T) error {
	var err error
	pull.WithDiscardingStatsCh(func(statsCh chan pull.Stats) {
		_, err = actions.Push(context.Background(), t.TempDir(), ref.FastForwardOnly, mainRef,
			ref.NewRemoteRef("origin", "main"), r.ddb, r.ddb, r.pushedCommit, statsCh)
	})
	return err
}

func (r pushTestRemote) requireIgnoredTableRows(t *testing.T, roots doltdb.Roots, expected uint64) {
	ctx := context.Background()
	tbl, ok, err := roots.Working.GetTable(ctx, doltdb.TableName{Name: "ignored_t"})
	require.NoError(t, err)
	require.True(t, ok, "ignored_t is missing from the working root")
	rows, err := tbl.GetRowData(ctx)
	require.NoError(t, err)
	count, err := rows.Count()
	require.NoError(t, err)
	require.Equal(t, expected, count)
}

func TestPushKeepsIgnoredTablesInWorkingSet(t *testing.T) {
	ctx := context.Background()
	remote := newPushTestRemote(t, "insert into t values (1);")

	require.NoError(t, remote.push(t))

	roots, err := remote.ddb.ResolveBranchRoots(ctx, mainRef)
	require.NoError(t, err)
	pushedRoot, err := remote.pushedCommit.GetRootValue(ctx)
	require.NoError(t, err)
	pushedRootHash, err := pushedRoot.HashOf()
	require.NoError(t, err)
	headHash, err := roots.Head.HashOf()
	require.NoError(t, err)
	stagedHash, err := roots.Staged.HashOf()
	require.NoError(t, err)
	require.Equal(t, pushedRootHash, headHash)
	require.Equal(t, pushedRootHash, stagedHash)
	remote.requireIgnoredTableRows(t, roots, 1)

	hasT, err := roots.Working.HasTable(ctx, doltdb.TableName{Name: "t"})
	require.NoError(t, err)
	require.True(t, hasT)
}

func TestPushFailsWhenPushedCommitAddsIgnoredTable(t *testing.T) {
	ctx := context.Background()
	remote := newPushTestRemote(t, "create table ignored_t (id int primary key);\n"+
		"insert into ignored_t values (100), (101);")
	before, err := remote.ddb.ResolveBranchRoots(ctx, mainRef)
	require.NoError(t, err)

	require.ErrorIs(t, remote.push(t), datas.ErrDirtyWorkspace)

	after, err := remote.ddb.ResolveBranchRoots(ctx, mainRef)
	require.NoError(t, err)
	beforeHead, err := before.Head.HashOf()
	require.NoError(t, err)
	afterHead, err := after.Head.HashOf()
	require.NoError(t, err)
	require.Equal(t, beforeHead, afterHead)
	remote.requireIgnoredTableRows(t, after, 1)
}
