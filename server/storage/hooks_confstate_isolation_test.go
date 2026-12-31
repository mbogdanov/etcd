// Copyright 2026 The etcd Authors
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

package storage

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"go.etcd.io/etcd/server/v3/etcdserver/cindex"
	"go.etcd.io/etcd/server/v3/storage/backend"
	"go.etcd.io/etcd/server/v3/storage/schema"
	"go.etcd.io/raft/v3/raftpb"
)

func TestSharedBackendHooksConfStateIsolation(t *testing.T) {
	lg := zaptest.NewLogger(t)
	dir := t.TempDir()

	// Seed snapshot DB (newbe) with newer ConfState cs100 = Voters [1, 2, 3].
	newPath := filepath.Join(dir, "new.db")
	seedBe := backend.New(backend.BackendConfig{
		Path:          newPath,
		BatchInterval: 10 * time.Second,
		BatchLimit:    10000,
		Logger:        lg,
	})
	cs100 := &raftpb.ConfState{Voters: []uint64{1, 2, 3}}
	tx := seedBe.BatchTx()
	tx.LockOutsideApply()
	tx.UnsafeCreateBucket(schema.Meta)
	schema.MustUnsafeSaveConfStateToBackend(lg, tx, cs100)
	tx.Unlock()
	seedBe.ForceCommit()
	require.NoError(t, seedBe.Close())

	oldPath := filepath.Join(dir, "old.db")
	ci := cindex.NewConsistentIndex(nil)
	hooks := NewBackendHooks(lg, ci)

	oldbe := backend.New(backend.BackendConfig{
		Path:          oldPath,
		BatchInterval: 10 * time.Second,
		BatchLimit:    10000,
		Logger:        lg,
		Hooks:         hooks,
	})
	ci.SetBackend(oldbe)
	otx := oldbe.BatchTx()
	otx.LockOutsideApply()
	otx.UnsafeCreateBucket(schema.Meta)
	otx.Unlock()
	oldbe.ForceCommit()

	// Direction 1: uncommitted ConfChange on oldbe must not overwrite newbe.
	hooks.SetConfState(&raftpb.ConfState{Voters: []uint64{1, 2}})

	newbe := backend.New(backend.BackendConfig{
		Path:          newPath,
		BatchInterval: 10 * time.Second,
		BatchLimit:    10000,
		Logger:        lg,
		Hooks:         hooks,
	})
	defer newbe.Close()
	ci.SetBackend(newbe)

	newbe.ForceCommit()
	rtx := newbe.ReadTx()
	rtx.RLock()
	gotDir1 := schema.UnsafeConfStateFromBackend(lg, rtx)
	rtx.RUnlock()
	require.NotNil(t, gotDir1)
	require.Equal(t, []uint64{1, 2, 3}, gotDir1.Voters)

	// Direction 2: async oldbe.Close() must not steal a post-snapshot
	// ConfChange meant for newbe.
	oldRead := oldbe.ReadTx()
	oldRead.RLock()
	closeDone := make(chan error, 1)
	go func() { closeDone <- oldbe.Close() }()
	time.Sleep(20 * time.Millisecond)

	hooks.SetConfState(&raftpb.ConfState{Voters: []uint64{1, 2, 3, 4}})
	ntx := newbe.BatchTx()
	ntx.LockInsideApply()
	ntx.UnsafePut(schema.Meta, []byte("dummy"), []byte("v"))
	ntx.Unlock()

	oldRead.RUnlock()
	require.NoError(t, <-closeDone)

	newbe.ForceCommit()
	rtx = newbe.ReadTx()
	rtx.RLock()
	gotDir2 := schema.UnsafeConfStateFromBackend(lg, rtx)
	rtx.RUnlock()
	require.NotNil(t, gotDir2)
	require.Equal(t, []uint64{1, 2, 3, 4}, gotDir2.Voters)
}
