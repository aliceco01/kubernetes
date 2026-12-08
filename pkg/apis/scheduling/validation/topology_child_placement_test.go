/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package validation

import (
	"testing"

	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/kubernetes/pkg/apis/scheduling"
	"k8s.io/utils/ptr"
)

func children(key string, maxGroups *int32) scheduling.TopologyConstraint {
	return scheduling.TopologyConstraint{Key: key, Scope: ptr.To(scheduling.TopologyConstraintScopeChildren), MaxGroupsPerDomain: maxGroups}
}

func TestValidateTopologyChildPlacement(t *testing.T) {
	cpgTests := map[string]struct {
		topology []scheduling.TopologyConstraint
		want     field.ErrorList
	}{
		"Self only": {
			topology: []scheduling.TopologyConstraint{{Key: "zone"}},
		},
		"explicit Self": {
			topology: []scheduling.TopologyConstraint{{Key: "zone", Scope: ptr.To(scheduling.TopologyConstraintScopeSelf)}},
		},
		"Children with maxGroupsPerDomain": {
			topology: []scheduling.TopologyConstraint{children("rack", ptr.To[int32](1))},
		},
		"Self and Children": {
			topology: []scheduling.TopologyConstraint{{Key: "zone"}, children("rack", ptr.To[int32](1))},
		},
		"Self and Children on the same key": {
			topology: []scheduling.TopologyConstraint{{Key: "rack"}, children("rack", ptr.To[int32](2))},
			want:     field.ErrorList{field.Invalid(field.NewPath("spec", "schedulingConstraints", "topology").Index(1).Child("key"), nil, "")},
		},
		"Children before Self on the same key": {
			topology: []scheduling.TopologyConstraint{children("rack", ptr.To[int32](1)), {Key: "rack"}},
			want:     field.ErrorList{field.Invalid(field.NewPath("spec", "schedulingConstraints", "topology").Index(0).Child("key"), nil, "")},
		},
		"Children without maxGroupsPerDomain": {
			topology: []scheduling.TopologyConstraint{children("rack", nil)},
			want:     field.ErrorList{field.Required(field.NewPath("spec", "schedulingConstraints", "topology").Index(0).Child("maxGroupsPerDomain"), "")},
		},
		"Self with maxGroupsPerDomain": {
			topology: []scheduling.TopologyConstraint{{Key: "zone", MaxGroupsPerDomain: ptr.To[int32](2)}},
			want:     field.ErrorList{field.Forbidden(field.NewPath("spec", "schedulingConstraints", "topology").Index(0).Child("maxGroupsPerDomain"), "")},
		},
		"two Self": {
			topology: []scheduling.TopologyConstraint{{Key: "zone"}, {Key: "rack"}},
			want:     field.ErrorList{field.Duplicate(field.NewPath("spec", "schedulingConstraints", "topology").Index(1).Child("scope"), nil)},
		},
		"two Children": {
			topology: []scheduling.TopologyConstraint{children("block", ptr.To[int32](1)), children("rack", ptr.To[int32](1))},
			want:     field.ErrorList{field.Duplicate(field.NewPath("spec", "schedulingConstraints", "topology").Index(1).Child("scope"), nil)},
		},
	}
	for name, tc := range cpgTests {
		t.Run("CompositePodGroup/"+name, func(t *testing.T) {
			cpg := mkCompositePodGroup(func(cpg *scheduling.CompositePodGroup) {
				cpg.Spec.SchedulingConstraints = &scheduling.CompositePodGroupSchedulingConstraints{Topology: tc.topology}
			})
			matchErrors(t, ValidateCompositePodGroup(cpg), tc.want)
		})
	}

	pgTests := map[string]struct {
		topology []scheduling.TopologyConstraint
		want     field.ErrorList
	}{
		"Self": {
			topology: []scheduling.TopologyConstraint{{Key: "rack"}},
		},
		"Children is rejected": {
			topology: []scheduling.TopologyConstraint{children("rack", ptr.To[int32](1))},
			want: field.ErrorList{
				field.Invalid(field.NewPath("spec", "schedulingConstraints", "topology").Index(0).Child("scope"), nil, ""),
				field.Forbidden(field.NewPath("spec", "schedulingConstraints", "topology").Index(0).Child("maxGroupsPerDomain"), ""),
			},
		},
	}
	for name, tc := range pgTests {
		t.Run("PodGroup/"+name, func(t *testing.T) {
			pg := mkPodGroup(func(pg *scheduling.PodGroup) {
				pg.Spec.SchedulingConstraints = &scheduling.PodGroupSchedulingConstraints{Topology: tc.topology}
			})
			matchErrors(t, ValidatePodGroup(pg), tc.want)
		})
	}
}

func matchErrors(t *testing.T, got, want field.ErrorList) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("expected %d errors, got %d: %v", len(want), len(got), got)
	}
	for i := range want {
		if got[i].Type != want[i].Type || got[i].Field != want[i].Field {
			t.Errorf("error %d: expected %s on %s, got %s on %s", i, want[i].Type, want[i].Field, got[i].Type, got[i].Field)
		}
	}
}
