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

func createTestActorTemplate(t *testing.T, s *Persistence, atespace, name string) {
	t.Helper()
	if _, err := s.CreateActorTemplate(context.Background(), &ateapi.ActorTemplate{
		Metadata: &ateapi.ResourceMetadata{Atespace: atespace, Name: name},
	}); err != nil {
		t.Fatalf("CreateActorTemplate(%q/%q) failed: %v", atespace, name, err)
	}
}

func TestUpdateActorTemplate_ConcurrentWriteReturnsConflict(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()
	createTestAtespace(t, s, "team-a")
	createTestActorTemplate(t, s, "team-a", "template-a")
	templateRef := resources.ActorTemplateRef{Atespace: "team-a", Name: "template-a"}
	created, err := s.GetActorTemplate(ctx, templateRef)
	if err != nil {
		t.Fatalf("GetActorTemplate failed: %v", err)
	}

	mutations := 0
	_, err = s.UpdateActorTemplate(ctx, templateRef, store.PreconditionFrom(created), func(toUpdate *ateapi.ActorTemplate) error {
		mutations++
		if _, err := s.UpdateActorTemplate(ctx, templateRef, store.PreconditionFrom(created), func(concurrent *ateapi.ActorTemplate) error {
			concurrent.WorkerSelector = &ateapi.Selector{MatchLabels: map[string]string{"tier": "paid"}}
			return nil
		}); err != nil {
			return fmt.Errorf("concurrent actor template update: %w", err)
		}
		toUpdate.Status = &ateapi.ActorTemplateStatus{GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{
			ErrorMessage: "LosingUpdate",
		}}
		return nil
	})
	if !errors.Is(err, store.ErrVersionConflict) {
		t.Fatalf("UpdateActorTemplate error = %v, want ErrVersionConflict", err)
	}
	if mutations != 1 {
		t.Errorf("mutation ran %d times, want 1", mutations)
	}
	stored, err := s.GetActorTemplate(ctx, templateRef)
	if err != nil {
		t.Fatalf("GetActorTemplate failed: %v", err)
	}
	if got := stored.GetWorkerSelector().GetMatchLabels()["tier"]; got != "paid" {
		t.Errorf("worker selector tier = %q, want paid", got)
	}
	if got := stored.GetStatus().GetGoldenSnapshotStatus().GetErrorMessage(); got != "" {
		t.Errorf("status error message = %q, want empty: losing update was persisted", got)
	}
}

func TestGetActorTemplate_BackfillsDefaults(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()
	createTestAtespace(t, s, "team-a")

	if _, err := s.CreateActorTemplate(ctx, &ateapi.ActorTemplate{
		Metadata:       &ateapi.ResourceMetadata{Atespace: "team-a", Name: "template-a"},
		SnapshotConfig: &ateapi.SnapshotConfig{},
	}); err != nil {
		t.Fatalf("CreateActorTemplate failed: %v", err)
	}

	templateRef := resources.ActorTemplateRef{Atespace: "team-a", Name: "template-a"}
	got, err := s.GetActorTemplate(ctx, templateRef)
	if err != nil {
		t.Fatalf("GetActorTemplate failed: %v", err)
	}
	want := &ateapi.SnapshotConfig{
		PreferredFidelity:    ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
		GoldenSnapshotConfig: &ateapi.GoldenSnapshotConfig{Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_ENABLED},
	}
	if diff := cmp.Diff(want, got.GetSnapshotConfig(), protocmp.Transform()); diff != "" {
		t.Errorf("GetActorTemplate did not backfill snapshot_config defaults (-want +got):\n%s", diff)
	}

	// ListActorTemplates decodes rows on its own path; it must backfill too.
	page, err := s.ListActorTemplates(ctx, "team-a", store.ListOptions{PageSize: 10})
	if err != nil {
		t.Fatalf("ListActorTemplates failed: %v", err)
	}
	if len(page.Items) != 1 {
		t.Fatalf("ListActorTemplates returned %d items, want 1", len(page.Items))
	}
	if diff := cmp.Diff(want, page.Items[0].GetSnapshotConfig(), protocmp.Transform()); diff != "" {
		t.Errorf("ListActorTemplates did not backfill snapshot_config defaults (-want +got):\n%s", diff)
	}
}

func TestUpdateActorTemplate_DiscardsMetadataEdits(t *testing.T) {
	ref := resources.ActorTemplateRef{Atespace: "team-a", Name: "template-a"}
	testUpdateDiscardsMetadataEdits(t,
		func(t *testing.T, s *Persistence) *ateapi.ActorTemplate {
			createTestActorTemplate(t, s, ref.Atespace, ref.Name)
			tmpl, err := s.GetActorTemplate(t.Context(), ref)
			if err != nil {
				t.Fatalf("GetActorTemplate failed: %v", err)
			}
			return tmpl
		},
		func(ctx context.Context, s *Persistence, pc store.Precondition, mutate func(*ateapi.ActorTemplate) error) (*ateapi.ActorTemplate, error) {
			return s.UpdateActorTemplate(ctx, ref, pc, mutate)
		},
		func(ctx context.Context, s *Persistence) (*ateapi.ActorTemplate, error) {
			return s.GetActorTemplate(ctx, ref)
		})
}

func TestActorTemplate_StructuralTuples(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := t.Context()
	createTestAtespace(t, s, "team-a")

	tmpl := &ateapi.ActorTemplate{
		Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "tmpl-a"},
	}
	created, err := s.CreateActorTemplate(ctx, tmpl)
	if err != nil {
		t.Fatalf("CreateActorTemplate failed: %v", err)
	}
	wantTuples := []string{authz.RelationParentAtespace + " " + authz.AtespaceObject("team-a")}
	if diff := cmp.Diff(wantTuples, objectTuples(t, s, "actor_template", "team-a/tmpl-a")); diff != "" {
		t.Fatalf("tuples after create (-want +got):\n%s", diff)
	}

	if _, err := s.CreateActorTemplate(ctx, tmpl); !errors.Is(err, store.ErrAlreadyExists) {
		t.Fatalf("duplicate CreateActorTemplate = %v, want ErrAlreadyExists", err)
	}
	if diff := cmp.Diff(wantTuples, objectTuples(t, s, "actor_template", "team-a/tmpl-a")); diff != "" {
		t.Errorf("tuples after duplicate create (-want +got):\n%s", diff)
	}

	missingTmpl := &ateapi.ActorTemplate{
		Metadata: &ateapi.ResourceMetadata{Atespace: "missing-space", Name: "tmpl-a"},
	}
	if _, err := s.CreateActorTemplate(ctx, missingTmpl); !errors.Is(err, store.ErrFailedPrecondition) {
		t.Fatalf("CreateActorTemplate in missing atespace = %v, want ErrFailedPrecondition", err)
	}
	if got := objectTuples(t, s, "actor_template", "missing-space/tmpl-a"); len(got) != 0 {
		t.Errorf("tuples for missing-atespace actor template = %v, want none", got)
	}

	ref := resources.ActorTemplateRefFromActorTemplate(created)
	marked, err := s.MarkActorTemplateForDeletion(ctx, ref, store.PreconditionFrom(created), nil)
	if err != nil {
		t.Fatalf("MarkActorTemplateForDeletion failed: %v", err)
	}
	if diff := cmp.Diff(wantTuples, objectTuples(t, s, "actor_template", "team-a/tmpl-a")); diff != "" {
		t.Errorf("tuples after MarkActorTemplateForDeletion (-want +got):\n%s", diff)
	}

	if _, err := s.DeleteActorTemplate(ctx, ref, store.Precondition{UID: marked.GetMetadata().GetUid(), Version: marked.GetMetadata().GetVersion() + 1}); !errors.Is(err, store.ErrVersionConflict) {
		t.Fatalf("wrong-version DeleteActorTemplate = %v, want ErrVersionConflict", err)
	}
	if diff := cmp.Diff(wantTuples, objectTuples(t, s, "actor_template", "team-a/tmpl-a")); diff != "" {
		t.Errorf("tuples after wrong-version delete (-want +got):\n%s", diff)
	}

	withFailingTupleWrite(t, s, func() {
		rollbackTmpl := &ateapi.ActorTemplate{
			Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "rollback-tmpl"},
		}
		if _, err := s.CreateActorTemplate(ctx, rollbackTmpl); err == nil {
			t.Fatal("CreateActorTemplate under failing tuple trigger succeeded, want error")
		}
		if _, err := s.GetActorTemplate(ctx, resources.ActorTemplateRef{Atespace: "team-a", Name: "rollback-tmpl"}); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("GetActorTemplate after rolled-back create = %v, want ErrNotFound", err)
		}
		if got := objectTuples(t, s, "actor_template", "team-a/rollback-tmpl"); len(got) != 0 {
			t.Errorf("tuples after rolled-back create = %v, want none", got)
		}

		if _, err := s.DeleteActorTemplate(ctx, ref, store.PreconditionFrom(marked)); err == nil {
			t.Fatal("DeleteActorTemplate under failing tuple trigger succeeded, want error")
		}
		if _, err := s.GetActorTemplate(ctx, ref); err != nil {
			t.Errorf("GetActorTemplate after rolled-back delete = %v, want intact actor template", err)
		}
		if diff := cmp.Diff(wantTuples, objectTuples(t, s, "actor_template", "team-a/tmpl-a")); diff != "" {
			t.Errorf("tuples after rolled-back delete (-want +got):\n%s", diff)
		}
	})

	if _, err := s.DeleteActorTemplate(ctx, ref, store.PreconditionFrom(marked)); err != nil {
		t.Fatalf("DeleteActorTemplate failed: %v", err)
	}
	if got := objectTuples(t, s, "actor_template", "team-a/tmpl-a"); len(got) != 0 {
		t.Errorf("tuples after delete = %v, want none", got)
	}
}
