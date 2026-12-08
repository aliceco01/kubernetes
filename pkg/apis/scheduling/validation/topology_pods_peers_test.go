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

func TestValidateTopologyPodsAndPeers(t *testing.T) {
	selector := &metav1.LabelSelector{MatchLabels: map[string]string{"app": "x"}}
	pods := func(maxPods *int32) scheduling.TopologyConstraint {
		return scheduling.TopologyConstraint{Key: "rack", Scope: ptr.To(scheduling.TopologyConstraintScopePods), MaxPodsPerDomain: maxPods}
	}
	peers := func(maxGroups *int32, s *metav1.LabelSelector) scheduling.TopologyConstraint {
		return scheduling.TopologyConstraint{Key: "rack", Scope: ptr.To(scheduling.TopologyConstraintScopePeers), MaxGroupsPerDomain: maxGroups, GroupSelector: s}
	}
	path := field.NewPath("spec", "schedulingConstraints", "topology")

	tests := map[string]struct {
		topology []scheduling.TopologyConstraint
		// wantPodGroup and wantComposite are the errors for the same constraints on each kind.
		wantPodGroup  field.ErrorList
		wantComposite field.ErrorList
	}{
		"Pods with maxPodsPerDomain": {
			topology: []scheduling.TopologyConstraint{pods(ptr.To[int32](1))},
			wantComposite: field.ErrorList{
				field.Invalid(path.Index(0).Child("scope"), nil, ""),
				field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), ""),
			},
		},
		"Pods without maxPodsPerDomain": {
			topology:      []scheduling.TopologyConstraint{pods(nil)},
			wantPodGroup:  field.ErrorList{field.Required(path.Index(0).Child("maxPodsPerDomain"), "")},
			wantComposite: field.ErrorList{field.Invalid(path.Index(0).Child("scope"), nil, "")},
		},
		"Pods with maxGroupsPerDomain and groupSelector": {
			topology: []scheduling.TopologyConstraint{{
				Key: "rack", Scope: ptr.To(scheduling.TopologyConstraintScopePods), MaxPodsPerDomain: ptr.To[int32](1),
				MaxGroupsPerDomain: ptr.To[int32](1), GroupSelector: selector,
			}},
			wantPodGroup: field.ErrorList{
				field.Forbidden(path.Index(0).Child("maxGroupsPerDomain"), ""),
				field.Forbidden(path.Index(0).Child("groupSelector"), ""),
			},
			wantComposite: field.ErrorList{
				field.Invalid(path.Index(0).Child("scope"), nil, ""),
				field.Forbidden(path.Index(0).Child("maxGroupsPerDomain"), ""),
				field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), ""),
				field.Forbidden(path.Index(0).Child("groupSelector"), ""),
			},
		},
		"Self and Pods": {
			topology: []scheduling.TopologyConstraint{{Key: "zone"}, pods(ptr.To[int32](1))},
			wantComposite: field.ErrorList{
				field.Invalid(path.Index(1).Child("scope"), nil, ""),
				field.Forbidden(path.Index(1).Child("maxPodsPerDomain"), ""),
			},
		},
		"two Pods": {
			topology:     []scheduling.TopologyConstraint{pods(ptr.To[int32](1)), pods(ptr.To[int32](2))},
			wantPodGroup: field.ErrorList{field.Duplicate(path.Index(1).Child("scope"), nil)},
			wantComposite: field.ErrorList{
				field.Invalid(path.Index(0).Child("scope"), nil, ""),
				field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), ""),
				field.Invalid(path.Index(1).Child("scope"), nil, ""),
				field.Forbidden(path.Index(1).Child("maxPodsPerDomain"), ""),
			},
		},
		"Self with maxPodsPerDomain": {
			topology:      []scheduling.TopologyConstraint{{Key: "zone", MaxPodsPerDomain: ptr.To[int32](2)}},
			wantPodGroup:  field.ErrorList{field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), "")},
			wantComposite: field.ErrorList{field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), "")},
		},
		"Peers with maxGroupsPerDomain and groupSelector": {
			topology: []scheduling.TopologyConstraint{peers(ptr.To[int32](1), selector)},
		},
		"Self and Peers": {
			topology: []scheduling.TopologyConstraint{{Key: "zone"}, peers(ptr.To[int32](2), selector)},
		},
		"Peers without maxGroupsPerDomain": {
			topology:      []scheduling.TopologyConstraint{peers(nil, selector)},
			wantPodGroup:  field.ErrorList{field.Required(path.Index(0).Child("maxGroupsPerDomain"), "")},
			wantComposite: field.ErrorList{field.Required(path.Index(0).Child("maxGroupsPerDomain"), "")},
		},
		"Peers without groupSelector": {
			topology:      []scheduling.TopologyConstraint{peers(ptr.To[int32](1), nil)},
			wantPodGroup:  field.ErrorList{field.Required(path.Index(0).Child("groupSelector"), "")},
			wantComposite: field.ErrorList{field.Required(path.Index(0).Child("groupSelector"), "")},
		},
		"Peers with an invalid groupSelector": {
			topology:      []scheduling.TopologyConstraint{peers(ptr.To[int32](1), &metav1.LabelSelector{MatchLabels: map[string]string{"not a key": "x"}})},
			wantPodGroup:  field.ErrorList{field.Invalid(path.Index(0).Child("groupSelector", "matchLabels"), nil, "")},
			wantComposite: field.ErrorList{field.Invalid(path.Index(0).Child("groupSelector", "matchLabels"), nil, "")},
		},
		"two Peers": {
			topology:      []scheduling.TopologyConstraint{peers(ptr.To[int32](1), selector), peers(ptr.To[int32](2), selector)},
			wantPodGroup:  field.ErrorList{field.Duplicate(path.Index(1).Child("scope"), nil)},
			wantComposite: field.ErrorList{field.Duplicate(path.Index(1).Child("scope"), nil)},
		},
		"Self with groupSelector": {
			topology:      []scheduling.TopologyConstraint{{Key: "zone", GroupSelector: selector}},
			wantPodGroup:  field.ErrorList{field.Forbidden(path.Index(0).Child("groupSelector"), "")},
			wantComposite: field.ErrorList{field.Forbidden(path.Index(0).Child("groupSelector"), "")},
		},
	}
	for name, tc := range tests {
		t.Run("PodGroup/"+name, func(t *testing.T) {
			pg := mkPodGroup(func(pg *scheduling.PodGroup) {
				pg.Spec.SchedulingConstraints = &scheduling.PodGroupSchedulingConstraints{Topology: tc.topology}
			})
			matchErrors(t, ValidatePodGroup(pg), tc.wantPodGroup)
		})
		t.Run("CompositePodGroup/"+name, func(t *testing.T) {
			cpg := mkCompositePodGroup(func(cpg *scheduling.CompositePodGroup) {
				cpg.Spec.SchedulingConstraints = &scheduling.CompositePodGroupSchedulingConstraints{Topology: tc.topology}
			})
			matchErrors(t, ValidateCompositePodGroup(cpg), tc.wantComposite)
		})
	}
}
