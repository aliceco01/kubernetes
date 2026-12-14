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

func childLimit(key string, maxGroups int32) scheduling.TopologySpreadingConstraint {
	return scheduling.TopologySpreadingConstraint{Key: key, MaxGroupsPerDomain: ptr.To(maxGroups)}
}

func TestValidateTopologyChildPlacement(t *testing.T) {
	path := field.NewPath("spec", "schedulingConstraints", "spreading")
	zone := []scheduling.TopologyConstraint{{Key: "zone"}}

	cpgTests := map[string]struct {
		topology  []scheduling.TopologyConstraint
		spreading []scheduling.TopologySpreadingConstraint
		want      field.ErrorList
	}{
		"topology only": {
			topology: zone,
		},
		"child limit": {
			spreading: []scheduling.TopologySpreadingConstraint{childLimit("rack", 1)},
		},
		"topology and child limit": {
			topology:  zone,
			spreading: []scheduling.TopologySpreadingConstraint{childLimit("rack", 1)},
		},
		"topology and child limit on the same key": {
			topology:  []scheduling.TopologyConstraint{{Key: "rack"}},
			spreading: []scheduling.TopologySpreadingConstraint{childLimit("rack", 2)},
			want:      field.ErrorList{field.Invalid(path.Index(0).Child("key"), nil, "")},
		},
		"neither limit set": {
			spreading: []scheduling.TopologySpreadingConstraint{{Key: "rack"}},
			want:      field.ErrorList{field.Required(path.Index(0), "")},
		},
		"both limits set": {
			spreading: []scheduling.TopologySpreadingConstraint{{Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1), MaxPodsPerDomain: ptr.To[int32](1)}},
			want:      field.ErrorList{field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), "")},
		},
		"two child limits": {
			spreading: []scheduling.TopologySpreadingConstraint{childLimit("block", 1), childLimit("rack", 1)},
			want:      field.ErrorList{field.Forbidden(path.Index(1).Child("maxGroupsPerDomain"), "")},
		},
	}
	for name, tc := range cpgTests {
		t.Run("CompositePodGroup/"+name, func(t *testing.T) {
			cpg := mkCompositePodGroup(func(cpg *scheduling.CompositePodGroup) {
				cpg.Spec.SchedulingConstraints = &scheduling.CompositePodGroupSchedulingConstraints{Topology: tc.topology, Spreading: tc.spreading}
			})
			matchErrors(t, ValidateCompositePodGroup(cpg), tc.want)
		})
	}

	pgTests := map[string]struct {
		spreading []scheduling.TopologySpreadingConstraint
		want      field.ErrorList
	}{
		"topology only": {},
		// A PodGroup has no children, so maxGroupsPerDomain needs a groupSelector.
		"child limit is rejected": {
			spreading: []scheduling.TopologySpreadingConstraint{childLimit("rack", 1)},
			want:      field.ErrorList{field.Required(path.Index(0).Child("groupSelector"), "")},
		},
	}
	for name, tc := range pgTests {
		t.Run("PodGroup/"+name, func(t *testing.T) {
			pg := mkPodGroup(func(pg *scheduling.PodGroup) {
				pg.Spec.SchedulingConstraints = &scheduling.PodGroupSchedulingConstraints{Topology: zone, Spreading: tc.spreading}
			})
			matchErrors(t, ValidatePodGroup(pg), tc.want)
		})
	}
}

func TestValidateWorkloadTemplateSpreading(t *testing.T) {
	podLimit := scheduling.TopologySpreadingConstraint{Key: "rack", MaxPodsPerDomain: ptr.To[int32](1)}
	// The workload has a top-level PodGroupTemplate and a CompositePodGroupTemplate with a
	// nested PodGroupTemplate, each with the given spreading constraints.
	workloadWith := func(pgt, cpgt, nested []scheduling.TopologySpreadingConstraint) *scheduling.Workload {
		policy := scheduling.PodGroupSchedulingPolicy{Basic: &scheduling.BasicSchedulingPolicy{}}
		return mkWorkload(func(w *scheduling.Workload) {
			w.Spec.PodGroupTemplates = []scheduling.PodGroupTemplate{{
				Name:                  "top",
				SchedulingPolicy:      policy,
				SchedulingConstraints: &scheduling.PodGroupSchedulingConstraints{Spreading: pgt},
			}}
			w.Spec.CompositePodGroupTemplates = []scheduling.CompositePodGroupTemplate{{
				Name:                  "root",
				SchedulingPolicy:      scheduling.CompositePodGroupSchedulingPolicy{Basic: &scheduling.CompositeBasicSchedulingPolicy{}},
				SchedulingConstraints: &scheduling.CompositePodGroupSchedulingConstraints{Topology: []scheduling.TopologyConstraint{{Key: "zone"}}, Spreading: cpgt},
				PodGroupTemplates: []scheduling.PodGroupTemplate{{
					Name:                  "nested",
					SchedulingPolicy:      policy,
					SchedulingConstraints: &scheduling.PodGroupSchedulingConstraints{Spreading: nested},
				}},
			}}
		})
	}
	pgtPath := field.NewPath("spec", "podGroupTemplates").Index(0).Child("schedulingConstraints", "spreading")
	cpgtPath := field.NewPath("spec", "compositePodGroupTemplates").Index(0).Child("schedulingConstraints", "spreading")
	nestedPath := field.NewPath("spec", "compositePodGroupTemplates").Index(0).Child("podGroupTemplates").Index(0).Child("schedulingConstraints", "spreading")

	tests := map[string]struct {
		workload *scheduling.Workload
		want     field.ErrorList
	}{
		"each template with the form its kind accepts": {
			workload: workloadWith(
				[]scheduling.TopologySpreadingConstraint{podLimit},
				[]scheduling.TopologySpreadingConstraint{childLimit("rack", 1)},
				[]scheduling.TopologySpreadingConstraint{podLimit},
			),
		},
		"each template with the form of the other kind": {
			workload: workloadWith(
				[]scheduling.TopologySpreadingConstraint{childLimit("rack", 1)},
				[]scheduling.TopologySpreadingConstraint{podLimit},
				[]scheduling.TopologySpreadingConstraint{childLimit("rack", 1)},
			),
			want: field.ErrorList{
				field.Required(pgtPath.Index(0).Child("groupSelector"), ""),
				field.Forbidden(cpgtPath.Index(0).Child("maxPodsPerDomain"), ""),
				field.Required(nestedPath.Index(0).Child("groupSelector"), ""),
			},
		},
		"child limit on the topology key of a template": {
			workload: workloadWith(nil, []scheduling.TopologySpreadingConstraint{childLimit("zone", 1)}, nil),
			want:     field.ErrorList{field.Invalid(cpgtPath.Index(0).Child("key"), nil, "")},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			matchErrors(t, ValidateWorkload(tc.workload), tc.want)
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
