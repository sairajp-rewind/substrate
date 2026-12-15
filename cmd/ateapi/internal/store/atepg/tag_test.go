// Copyright 2026 The Agent Substrate Authors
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

package atepg

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/authz"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/testing/protocmp"
)

// createTestTag creates tagName over its own copy of an actor's
// external snapshot, already finalized.
func createTestTag(t *testing.T, s *Persistence, tagAtespace, tagName string) *ateapi.Tag {
	t.Helper()
	tag, err := s.CreateTag(context.Background(), &ateapi.Tag{
		Metadata: &ateapi.ResourceMetadata{Atespace: tagAtespace, Name: tagName},
		Scope:    ateapi.TagScope_TAG_SCOPE_ATESPACE,
		Status: &ateapi.TagStatus{
			Snapshot: &ateapi.Snapshot{
				Generation: 1,
				Owner:      ateapi.SnapshotOwner_SNAPSHOT_OWNER_TAG,
				Fidelity:   ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
				DurableSnapshot: &ateapi.SnapshotStorage{
					State:  ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED,
					Object: &ateapi.ObjectSnapshot{SnapshotUri: "gs://bucket/atespaces/" + tagAtespace + "/tags/" + tagName},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateTag(%s/%s) failed: %v", tagAtespace, tagName, err)
	}
	return tag
}

func TestUpdateTag_CASPreventsDeleteRecreateABA(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()
	createTestAtespace(t, s, "team-a")
	original := createTestTag(t, s, "team-a", "tag-a")

	mutations := 0
	var recreated *ateapi.Tag
	_, err := s.UpdateTag(ctx, resources.TagRef{Atespace: "team-a", Name: "tag-a"}, store.PreconditionFrom(original), func(toUpdate *ateapi.Tag) error {
		mutations++
		if _, err := s.DeleteTag(ctx, resources.TagRef{Atespace: "team-a", Name: "tag-a"}, store.Precondition{}); err != nil {
			return fmt.Errorf("deleting original tag: %w", err)
		}
		recreated = createTestTag(t, s, "team-a", "tag-a")
		toUpdate.Scope = ateapi.TagScope_TAG_SCOPE_PUBLISHED
		return nil
	})
	if !errors.Is(err, store.ErrVersionConflict) {
		t.Fatalf("UpdateTag error = %v, want ErrVersionConflict", err)
	}
	if mutations != 1 {
		t.Errorf("guarded mutation ran %d times, want 1", mutations)
	}
	stored, err := s.GetTag(ctx, resources.TagRef{Atespace: "team-a", Name: "tag-a"})
	if err != nil {
		t.Fatalf("GetTag failed: %v", err)
	}
	if diff := cmp.Diff(recreated, stored, protocmp.Transform()); diff != "" {
		t.Errorf("recreated tag was overwritten (-want +got):\n%s", diff)
	}
}

func TestCreateTag_TagForeignKeyErrors(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()
	createTestAtespace(t, s, "team-a")

	// A tag in an atespace that does not exist trips the tag's atespace FK.
	_, err := s.CreateTag(ctx, &ateapi.Tag{
		Metadata: &ateapi.ResourceMetadata{Atespace: "gone", Name: "latest"},
		Status:   &ateapi.TagStatus{},
	})
	if !errors.Is(err, store.ErrFailedPrecondition) {
		t.Errorf("missing tag atespace error = %v, want ErrFailedPrecondition", err)
	}
}

func TestUpdateTag_DiscardsMetadataEdits(t *testing.T) {
	ref := resources.TagRef{Atespace: "team-a", Name: "tag-a"}
	testUpdateDiscardsMetadataEdits(t,
		func(t *testing.T, s *Persistence) *ateapi.Tag {
			return createTestTag(t, s, ref.Atespace, ref.Name)
		},
		func(ctx context.Context, s *Persistence, pc store.Precondition, mutate func(*ateapi.Tag) error) (*ateapi.Tag, error) {
			return s.UpdateTag(ctx, ref, pc, mutate)
		},
		func(ctx context.Context, s *Persistence) (*ateapi.Tag, error) {
			return s.GetTag(ctx, ref)
		})
}

func TestTag_StructuralTuples(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := t.Context()
	createTestAtespace(t, s, "team-a")

	tag := &ateapi.Tag{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "v1"},
		Scope:    ateapi.TagScope_TAG_SCOPE_ATESPACE,
		Status:   &ateapi.TagStatus{},
	}
	created, err := s.CreateTag(ctx, tag)
	if err != nil {
		t.Fatalf("CreateTag failed: %v", err)
	}
	wantTuples := []string{authz.RelationParentAtespace + " " + authz.AtespaceObject("team-a")}
	if diff := cmp.Diff(wantTuples, objectTuples(t, s, "tag", "team-a/v1")); diff != "" {
		t.Fatalf("tuples after create (-want +got):\n%s", diff)
	}

	if _, err := s.CreateTag(ctx, tag); !errors.Is(err, store.ErrAlreadyExists) {
		t.Fatalf("duplicate CreateTag = %v, want ErrAlreadyExists", err)
	}
	if diff := cmp.Diff(wantTuples, objectTuples(t, s, "tag", "team-a/v1")); diff != "" {
		t.Errorf("tuples after duplicate create (-want +got):\n%s", diff)
	}

	missingTag := &ateapi.Tag{
		Metadata: &ateapi.ResourceMetadata{Atespace: "missing-space", Name: "v1"},
		Status:   &ateapi.TagStatus{},
	}
	if _, err := s.CreateTag(ctx, missingTag); !errors.Is(err, store.ErrFailedPrecondition) {
		t.Fatalf("CreateTag in missing atespace = %v, want ErrFailedPrecondition", err)
	}
	if got := objectTuples(t, s, "tag", "missing-space/v1"); len(got) != 0 {
		t.Errorf("tuples for missing-atespace tag = %v, want none", got)
	}

	ref := resources.TagRefFromTag(created)
	marked, err := s.MarkTagForDeletion(ctx, ref, store.PreconditionFrom(created), nil)
	if err != nil {
		t.Fatalf("MarkTagForDeletion failed: %v", err)
	}
	if diff := cmp.Diff(wantTuples, objectTuples(t, s, "tag", "team-a/v1")); diff != "" {
		t.Errorf("tuples after MarkTagForDeletion (-want +got):\n%s", diff)
	}

	if _, err := s.DeleteTag(ctx, ref, store.Precondition{UID: marked.GetMetadata().GetUid(), Version: marked.GetMetadata().GetVersion() + 1}); !errors.Is(err, store.ErrVersionConflict) {
		t.Fatalf("wrong-version DeleteTag = %v, want ErrVersionConflict", err)
	}
	if diff := cmp.Diff(wantTuples, objectTuples(t, s, "tag", "team-a/v1")); diff != "" {
		t.Errorf("tuples after wrong-version delete (-want +got):\n%s", diff)
	}

	withFailingTupleWrite(t, s, func() {
		rollbackTag := &ateapi.Tag{
			Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "rollback-v1"},
			Scope:    ateapi.TagScope_TAG_SCOPE_ATESPACE,
			Status:   &ateapi.TagStatus{},
		}
		if _, err := s.CreateTag(ctx, rollbackTag); err == nil {
			t.Fatal("CreateTag under failing tuple trigger succeeded, want error")
		}
		if _, err := s.GetTag(ctx, resources.TagRef{Atespace: "team-a", Name: "rollback-v1"}); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("GetTag after rolled-back create = %v, want ErrNotFound", err)
		}
		if got := objectTuples(t, s, "tag", "team-a/rollback-v1"); len(got) != 0 {
			t.Errorf("tuples after rolled-back create = %v, want none", got)
		}

		if _, err := s.DeleteTag(ctx, ref, store.PreconditionFrom(marked)); err == nil {
			t.Fatal("DeleteTag under failing tuple trigger succeeded, want error")
		}
		if _, err := s.GetTag(ctx, ref); err != nil {
			t.Errorf("GetTag after rolled-back delete = %v, want intact tag", err)
		}
		if diff := cmp.Diff(wantTuples, objectTuples(t, s, "tag", "team-a/v1")); diff != "" {
			t.Errorf("tuples after rolled-back delete (-want +got):\n%s", diff)
		}
	})

	if _, err := s.DeleteTag(ctx, ref, store.PreconditionFrom(marked)); err != nil {
		t.Fatalf("DeleteTag failed: %v", err)
	}
	if got := objectTuples(t, s, "tag", "team-a/v1"); len(got) != 0 {
		t.Errorf("tuples after delete = %v, want none", got)
	}
}
