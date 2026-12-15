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

func childLimit(key string, maxGroups int32) scheduling.TopologyDistributionConstraint {
	return scheduling.TopologyDistributionConstraint{Type: scheduling.TopologyDistributionChildGroups, Key: key, MaxGroupsPerDomain: ptr.To(maxGroups)}
}

func TestValidatePodGroupTopologyDistribution(t *testing.T) {
	path := field.NewPath("spec", "schedulingConstraints", "distribution")
	zone := []scheduling.TopologyConstraint{{Key: "zone"}}

	cpgTests := map[string]struct {
		topology     []scheduling.TopologyConstraint
		distribution []scheduling.TopologyDistributionConstraint
		want         field.ErrorList
	}{
		"topology only": {
			topology: zone,
		},
		"child limit": {
			distribution: []scheduling.TopologyDistributionConstraint{childLimit("rack", 1)},
		},
		"topology and child limit": {
			topology:     zone,
			distribution: []scheduling.TopologyDistributionConstraint{childLimit("rack", 1)},
		},
		"topology and child limit on the same key": {
			topology:     []scheduling.TopologyConstraint{{Key: "rack"}},
			distribution: []scheduling.TopologyDistributionConstraint{childLimit("rack", 2)},
			want:         field.ErrorList{field.Invalid(path.Index(0).Child("key"), nil, "")},
		},
		"ChildGroups without maxGroupsPerDomain": {
			distribution: []scheduling.TopologyDistributionConstraint{{Type: scheduling.TopologyDistributionChildGroups, Key: "rack"}},
			want:         field.ErrorList{field.Required(path.Index(0).Child("maxGroupsPerDomain"), "")},
		},
		"ChildGroups with maxPodsPerDomain": {
			distribution: []scheduling.TopologyDistributionConstraint{{
				Type: scheduling.TopologyDistributionChildGroups, Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1), MaxPodsPerDomain: ptr.To[int32](1),
			}},
			want: field.ErrorList{field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), "")},
		},
		"ChildGroups with only maxPodsPerDomain": {
			distribution: []scheduling.TopologyDistributionConstraint{{Type: scheduling.TopologyDistributionChildGroups, Key: "rack", MaxPodsPerDomain: ptr.To[int32](1)}},
			want: field.ErrorList{
				field.Required(path.Index(0).Child("maxGroupsPerDomain"), ""),
				field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), ""),
			},
		},
		// A missing or unknown type is rejected by declarative validation, which also reports
		// the other fields of the entry.
		"type missing": {
			distribution: []scheduling.TopologyDistributionConstraint{{Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1)}},
		},
		"unknown type": {
			distribution: []scheduling.TopologyDistributionConstraint{{Type: "Racks", Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1)}},
		},
	}
	for name, tc := range cpgTests {
		t.Run("CompositePodGroup/"+name, func(t *testing.T) {
			cpg := mkCompositePodGroup(func(cpg *scheduling.CompositePodGroup) {
				cpg.Spec.SchedulingConstraints = &scheduling.CompositePodGroupSchedulingConstraints{Topology: tc.topology, Distribution: tc.distribution}
			})
			matchErrors(t, ValidateCompositePodGroup(cpg), tc.want)
		})
	}

	pgTests := map[string]struct {
		distribution []scheduling.TopologyDistributionConstraint
		want         field.ErrorList
	}{
		"topology only": {},
		// A PodGroup has no children.
		"child limit is rejected": {
			distribution: []scheduling.TopologyDistributionConstraint{childLimit("rack", 1)},
			want:         field.ErrorList{field.NotSupported[string](path.Index(0).Child("type"), nil, nil)},
		},
	}
	for name, tc := range pgTests {
		t.Run("PodGroup/"+name, func(t *testing.T) {
			pg := mkPodGroup(func(pg *scheduling.PodGroup) {
				pg.Spec.SchedulingConstraints = &scheduling.PodGroupSchedulingConstraints{Topology: zone, Distribution: tc.distribution}
			})
			matchErrors(t, ValidatePodGroup(pg), tc.want)
		})
	}
}

func TestValidateWorkloadTemplateDistribution(t *testing.T) {
	podLimit := scheduling.TopologyDistributionConstraint{Type: scheduling.TopologyDistributionPods, Key: "rack", MaxPodsPerDomain: ptr.To[int32](1)}
	// The workload has a top-level PodGroupTemplate and a CompositePodGroupTemplate with a
	// nested PodGroupTemplate, each with the given distribution constraints.
	workloadWith := func(pgt, cpgt, nested []scheduling.TopologyDistributionConstraint) *scheduling.Workload {
		policy := scheduling.PodGroupSchedulingPolicy{Basic: &scheduling.BasicSchedulingPolicy{}}
		return mkWorkload(func(w *scheduling.Workload) {
			w.Spec.PodGroupTemplates = []scheduling.PodGroupTemplate{{
				Name:                  "top",
				SchedulingPolicy:      policy,
				SchedulingConstraints: &scheduling.PodGroupSchedulingConstraints{Distribution: pgt},
			}}
			w.Spec.CompositePodGroupTemplates = []scheduling.CompositePodGroupTemplate{{
				Name:                  "root",
				SchedulingPolicy:      scheduling.CompositePodGroupSchedulingPolicy{Basic: &scheduling.CompositeBasicSchedulingPolicy{}},
				SchedulingConstraints: &scheduling.CompositePodGroupSchedulingConstraints{Topology: []scheduling.TopologyConstraint{{Key: "zone"}}, Distribution: cpgt},
				PodGroupTemplates: []scheduling.PodGroupTemplate{{
					Name:                  "nested",
					SchedulingPolicy:      policy,
					SchedulingConstraints: &scheduling.PodGroupSchedulingConstraints{Distribution: nested},
				}},
			}}
		})
	}
	pgtPath := field.NewPath("spec", "podGroupTemplates").Index(0).Child("schedulingConstraints", "distribution")
	cpgtPath := field.NewPath("spec", "compositePodGroupTemplates").Index(0).Child("schedulingConstraints", "distribution")
	nestedPath := field.NewPath("spec", "compositePodGroupTemplates").Index(0).Child("podGroupTemplates").Index(0).Child("schedulingConstraints", "distribution")

	tests := map[string]struct {
		workload *scheduling.Workload
		want     field.ErrorList
	}{
		"each template with a type its kind accepts": {
			workload: workloadWith(
				[]scheduling.TopologyDistributionConstraint{podLimit},
				[]scheduling.TopologyDistributionConstraint{childLimit("rack", 1)},
				[]scheduling.TopologyDistributionConstraint{podLimit},
			),
		},
		"each template with a type of the other kind": {
			workload: workloadWith(
				[]scheduling.TopologyDistributionConstraint{childLimit("rack", 1)},
				[]scheduling.TopologyDistributionConstraint{podLimit},
				[]scheduling.TopologyDistributionConstraint{childLimit("rack", 1)},
			),
			want: field.ErrorList{
				field.NotSupported[string](pgtPath.Index(0).Child("type"), nil, nil),
				field.NotSupported[string](cpgtPath.Index(0).Child("type"), nil, nil),
				field.NotSupported[string](nestedPath.Index(0).Child("type"), nil, nil),
			},
		},
		"child limit on the topology key of a template": {
			workload: workloadWith(nil, []scheduling.TopologyDistributionConstraint{childLimit("zone", 1)}, nil),
			want:     field.ErrorList{field.Invalid(cpgtPath.Index(0).Child("key"), nil, "")},
		},
		"pod limit on the topology key of a template": {
			workload: func() *scheduling.Workload {
				w := workloadWith([]scheduling.TopologyDistributionConstraint{podLimit}, nil, []scheduling.TopologyDistributionConstraint{podLimit})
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
				peerLimit := scheduling.TopologyDistributionConstraint{
					Type: scheduling.TopologyDistributionPeerGroups,
					Key:  "rack", MaxGroupsPerDomain: ptr.To[int32](1),
					GroupSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "x"}},
				}
				w := workloadWith([]scheduling.TopologyDistributionConstraint{peerLimit}, nil, nil)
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
