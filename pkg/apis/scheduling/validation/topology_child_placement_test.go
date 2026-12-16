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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/kubernetes/pkg/apis/scheduling"
	"k8s.io/utils/ptr"
)

func childLimit(key string, maxGroups int32) scheduling.PodGroupTopologySpreadConstraint {
	return scheduling.PodGroupTopologySpreadConstraint{Type: scheduling.PodGroupTopologySpreadChildGroups, Key: key, MaxGroupsPerDomain: ptr.To(maxGroups)}
}

func TestValidatePodGroupTopologySpread(t *testing.T) {
	path := field.NewPath("spec", "schedulingConstraints", "topologySpread")
	zone := []scheduling.TopologyConstraint{{Key: "zone"}}

	cpgTests := map[string]struct {
		topology       []scheduling.TopologyConstraint
		topologySpread []scheduling.PodGroupTopologySpreadConstraint
		want           field.ErrorList
	}{
		"topology only": {
			topology: zone,
		},
		"child limit": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{childLimit("rack", 1)},
		},
		"topology and child limit": {
			topology:       zone,
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{childLimit("rack", 1)},
		},
		"topology and child limit on the same key": {
			topology:       []scheduling.TopologyConstraint{{Key: "rack"}},
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{childLimit("rack", 2)},
			want:           field.ErrorList{field.Invalid(path.Index(0).Child("key"), nil, "")},
		},
		"ChildGroups without maxGroupsPerDomain": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{{Type: scheduling.PodGroupTopologySpreadChildGroups, Key: "rack"}},
			want:           field.ErrorList{field.Required(path.Index(0).Child("maxGroupsPerDomain"), "")},
		},
		"ChildGroups with maxPodsPerDomain": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{{
				Type: scheduling.PodGroupTopologySpreadChildGroups, Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1), MaxPodsPerDomain: ptr.To[int32](1),
			}},
			want: field.ErrorList{field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), "")},
		},
		"ChildGroups with only maxPodsPerDomain": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{{Type: scheduling.PodGroupTopologySpreadChildGroups, Key: "rack", MaxPodsPerDomain: ptr.To[int32](1)}},
			want: field.ErrorList{
				field.Required(path.Index(0).Child("maxGroupsPerDomain"), ""),
				field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), ""),
			},
		},
		// A missing or unknown type is rejected by declarative validation, which also reports
		// the other fields of the entry.
		"type missing": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{{Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1)}},
		},
		"unknown type": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{{Type: "Racks", Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1)}},
		},
	}
	for name, tc := range cpgTests {
		t.Run("CompositePodGroup/"+name, func(t *testing.T) {
			cpg := mkCompositePodGroup(func(cpg *scheduling.CompositePodGroup) {
				cpg.Spec.SchedulingConstraints = &scheduling.CompositePodGroupSchedulingConstraints{Topology: tc.topology, TopologySpread: tc.topologySpread}
			})
			matchErrors(t, ValidateCompositePodGroup(cpg), tc.want)
		})
	}

	pgTests := map[string]struct {
		topologySpread []scheduling.PodGroupTopologySpreadConstraint
		want           field.ErrorList
	}{
		"topology only": {},
		// A PodGroup has no children.
		"child limit is rejected": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{childLimit("rack", 1)},
			want:           field.ErrorList{field.NotSupported[string](path.Index(0).Child("type"), nil, nil)},
		},
	}
	for name, tc := range pgTests {
		t.Run("PodGroup/"+name, func(t *testing.T) {
			pg := mkPodGroup(func(pg *scheduling.PodGroup) {
				pg.Spec.SchedulingConstraints = &scheduling.PodGroupSchedulingConstraints{Topology: zone, TopologySpread: tc.topologySpread}
			})
			matchErrors(t, ValidatePodGroup(pg), tc.want)
		})
	}
}

func TestValidateWorkloadTemplateTopologySpread(t *testing.T) {
	podLimit := scheduling.PodGroupTopologySpreadConstraint{Type: scheduling.PodGroupTopologySpreadPods, Key: "rack", MaxPodsPerDomain: ptr.To[int32](1)}
	// The workload has a top-level PodGroupTemplate and a CompositePodGroupTemplate with a
	// nested PodGroupTemplate, each with the given topology spread constraints.
	workloadWith := func(pgt, cpgt, nested []scheduling.PodGroupTopologySpreadConstraint) *scheduling.Workload {
		policy := scheduling.PodGroupSchedulingPolicy{Basic: &scheduling.BasicSchedulingPolicy{}}
		return mkWorkload(func(w *scheduling.Workload) {
			w.Spec.PodGroupTemplates = []scheduling.PodGroupTemplate{{
				Name:                  "top",
				SchedulingPolicy:      policy,
				SchedulingConstraints: &scheduling.PodGroupSchedulingConstraints{TopologySpread: pgt},
			}}
			w.Spec.CompositePodGroupTemplates = []scheduling.CompositePodGroupTemplate{{
				Name:                  "root",
				SchedulingPolicy:      scheduling.CompositePodGroupSchedulingPolicy{Basic: &scheduling.CompositeBasicSchedulingPolicy{}},
				SchedulingConstraints: &scheduling.CompositePodGroupSchedulingConstraints{Topology: []scheduling.TopologyConstraint{{Key: "zone"}}, TopologySpread: cpgt},
				PodGroupTemplates: []scheduling.PodGroupTemplate{{
					Name:                  "nested",
					SchedulingPolicy:      policy,
					SchedulingConstraints: &scheduling.PodGroupSchedulingConstraints{TopologySpread: nested},
				}},
			}}
		})
	}
	pgtPath := field.NewPath("spec", "podGroupTemplates").Index(0).Child("schedulingConstraints", "topologySpread")
	cpgtPath := field.NewPath("spec", "compositePodGroupTemplates").Index(0).Child("schedulingConstraints", "topologySpread")
	nestedPath := field.NewPath("spec", "compositePodGroupTemplates").Index(0).Child("podGroupTemplates").Index(0).Child("schedulingConstraints", "topologySpread")

	tests := map[string]struct {
		workload *scheduling.Workload
		want     field.ErrorList
	}{
		"each template with a type its kind accepts": {
			workload: workloadWith(
				[]scheduling.PodGroupTopologySpreadConstraint{podLimit},
				[]scheduling.PodGroupTopologySpreadConstraint{childLimit("rack", 1)},
				[]scheduling.PodGroupTopologySpreadConstraint{podLimit},
			),
		},
		"each template with a type of the other kind": {
			workload: workloadWith(
				[]scheduling.PodGroupTopologySpreadConstraint{childLimit("rack", 1)},
				[]scheduling.PodGroupTopologySpreadConstraint{podLimit},
				[]scheduling.PodGroupTopologySpreadConstraint{childLimit("rack", 1)},
			),
			want: field.ErrorList{
				field.NotSupported[string](pgtPath.Index(0).Child("type"), nil, nil),
				field.NotSupported[string](cpgtPath.Index(0).Child("type"), nil, nil),
				field.NotSupported[string](nestedPath.Index(0).Child("type"), nil, nil),
			},
		},
		"child limit on the topology key of a template": {
			workload: workloadWith(nil, []scheduling.PodGroupTopologySpreadConstraint{childLimit("zone", 1)}, nil),
			want:     field.ErrorList{field.Invalid(cpgtPath.Index(0).Child("key"), nil, "")},
		},
		"pod limit on the topology key of a template": {
			workload: func() *scheduling.Workload {
				w := workloadWith([]scheduling.PodGroupTopologySpreadConstraint{podLimit}, nil, []scheduling.PodGroupTopologySpreadConstraint{podLimit})
				rack := []scheduling.TopologyConstraint{{Key: "rack"}}
				w.Spec.PodGroupTemplates[0].SchedulingConstraints.Topology = rack
				w.Spec.CompositePodGroupTemplates[0].PodGroupTemplates[0].SchedulingConstraints.Topology = rack
				return w
			}(),
			want: field.ErrorList{
				field.Invalid(pgtPath.Index(0).Child("key"), nil, ""),
				field.Invalid(nestedPath.Index(0).Child("key"), nil, ""),
			},
		},
		"peer limit on the topology key of a template": {
			workload: func() *scheduling.Workload {
				peerLimit := scheduling.PodGroupTopologySpreadConstraint{
					Type: scheduling.PodGroupTopologySpreadPeerGroups,
					Key:  "rack", MaxGroupsPerDomain: ptr.To[int32](1),
					GroupSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "x"}},
				}
				w := workloadWith([]scheduling.PodGroupTopologySpreadConstraint{peerLimit}, nil, nil)
				w.Spec.PodGroupTemplates[0].SchedulingConstraints.Topology = []scheduling.TopologyConstraint{{Key: "rack"}}
				return w
			}(),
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
