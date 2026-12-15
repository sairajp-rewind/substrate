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
	"errors"
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/authz"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
)

func TestAtespace_StructuralTuples(t *testing.T) {
	p := setupPostgresPersistence(t)
	ctx := t.Context()

	createdSpace, err := p.CreateAtespace(ctx, newTestAtespace("team-a"))
	if err != nil {
		t.Fatalf("CreateAtespace failed: %v", err)
	}
	wantParent := authz.RelationParentGlobal + " " + authz.GlobalRootObject
	if diff := cmp.Diff([]string{wantParent}, objectTuples(t, p, "atespace", "team-a")); diff != "" {
		t.Fatalf("tuples after create (-want +got):\n%s", diff)
	}

	if _, err := p.CreateAtespace(ctx, newTestAtespace("team-a")); !errors.Is(err, store.ErrAlreadyExists) {
		t.Fatalf("duplicate CreateAtespace = %v, want ErrAlreadyExists", err)
	}
	if diff := cmp.Diff([]string{wantParent}, objectTuples(t, p, "atespace", "team-a")); diff != "" {
		t.Errorf("tuples after duplicate create (-want +got):\n%s", diff)
	}

	created, err := p.CreateAtespaceAccessPolicy(ctx, "team-a", &ateapi.AccessPolicy{
		Metadata: &ateapi.ResourceMetadata{Name: "default"},
		Bindings: []*ateapi.Binding{{Role: authz.RoleEditor, Members: []string{"user:bob"}}},
	})
	if err != nil {
		t.Fatalf("CreateAtespaceAccessPolicy failed: %v", err)
	}
	wantWithEditor := []string{"editor user:bob", wantParent}
	if diff := cmp.Diff(wantWithEditor, objectTuples(t, p, "atespace", "team-a")); diff != "" {
		t.Errorf("tuples after CreateAtespaceAccessPolicy (-want +got):\n%s", diff)
	}

	updated, err := p.UpdateAtespaceAccessPolicy(ctx, "team-a", store.PreconditionFrom(created), func(ap *ateapi.AccessPolicy) error {
		ap.Bindings = []*ateapi.Binding{{Role: authz.RoleViewer, Members: []string{"user:carol"}}}
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateAtespaceAccessPolicy failed: %v", err)
	}
	wantWithViewer := []string{wantParent, "viewer user:carol"}
	if diff := cmp.Diff(wantWithViewer, objectTuples(t, p, "atespace", "team-a")); diff != "" {
		t.Errorf("tuples after UpdateAtespaceAccessPolicy (-want +got):\n%s", diff)
	}

	if _, err := p.DeleteAtespaceAccessPolicy(ctx, "team-a", store.PreconditionFrom(updated)); err != nil {
		t.Fatalf("DeleteAtespaceAccessPolicy failed: %v", err)
	}
	if diff := cmp.Diff([]string{wantParent}, objectTuples(t, p, "atespace", "team-a")); diff != "" {
		t.Errorf("tuples after DeleteAtespaceAccessPolicy (-want +got):\n%s", diff)
	}

	// Re-add an access policy and verify precondition failure and rollback leave both rows and tuples intact.
	if _, err := p.CreateAtespaceAccessPolicy(ctx, "team-a", &ateapi.AccessPolicy{
		Metadata: &ateapi.ResourceMetadata{Name: "default"},
		Bindings: []*ateapi.Binding{{Role: authz.RoleOwner, Members: []string{"user:alice"}}},
	}); err != nil {
		t.Fatalf("CreateAtespaceAccessPolicy failed: %v", err)
	}
	wantWithOwner := []string{"owner user:alice", wantParent}
	if _, err := p.DeleteAtespace(ctx, "team-a", store.Precondition{UID: createdSpace.GetMetadata().GetUid(), Version: createdSpace.GetMetadata().GetVersion() + 1}); !errors.Is(err, store.ErrVersionConflict) {
		t.Fatalf("wrong-version DeleteAtespace = %v, want ErrVersionConflict", err)
	}
	if _, err := p.GetAtespace(ctx, "team-a"); err != nil {
		t.Errorf("GetAtespace after wrong-version delete = %v, want intact atespace", err)
	}
	if _, err := p.GetAtespaceAccessPolicy(ctx, "team-a"); err != nil {
		t.Errorf("GetAtespaceAccessPolicy after wrong-version delete = %v, want intact policy", err)
	}
	if diff := cmp.Diff(wantWithOwner, objectTuples(t, p, "atespace", "team-a")); diff != "" {
		t.Errorf("tuples after wrong-version delete (-want +got):\n%s", diff)
	}

	withFailingTupleWrite(t, p, func() {
		if _, err := p.CreateAtespace(ctx, newTestAtespace("rollback-space")); err == nil {
			t.Fatal("CreateAtespace under failing tuple trigger succeeded, want error")
		}
		if _, err := p.GetAtespace(ctx, "rollback-space"); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("GetAtespace after rolled-back create = %v, want ErrNotFound", err)
		}
		if got := objectTuples(t, p, "atespace", "rollback-space"); len(got) != 0 {
			t.Errorf("tuples after rolled-back create = %v, want none", got)
		}

		if _, err := p.DeleteAtespace(ctx, "team-a", store.Precondition{}); err == nil {
			t.Fatal("DeleteAtespace under failing tuple trigger succeeded, want error")
		}
		if _, err := p.GetAtespace(ctx, "team-a"); err != nil {
			t.Errorf("GetAtespace after rolled-back delete = %v, want intact atespace", err)
		}
		if _, err := p.GetAtespaceAccessPolicy(ctx, "team-a"); err != nil {
			t.Errorf("GetAtespaceAccessPolicy after rolled-back delete = %v, want intact policy", err)
		}
		if diff := cmp.Diff(wantWithOwner, objectTuples(t, p, "atespace", "team-a")); diff != "" {
			t.Errorf("tuples after rolled-back delete (-want +got):\n%s", diff)
		}
	})

	if _, err := p.DeleteAtespace(ctx, "team-a", store.Precondition{}); err != nil {
		t.Fatalf("DeleteAtespace failed: %v", err)
	}
	if got := objectTuples(t, p, "atespace", "team-a"); len(got) != 0 {
		t.Errorf("tuples after DeleteAtespace = %v, want none", got)
	}
}
