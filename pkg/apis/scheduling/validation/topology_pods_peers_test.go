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
	podLimit := func(maxPods int32) scheduling.TopologyDistributionConstraint {
		return scheduling.TopologyDistributionConstraint{Key: "rack", MaxPodsPerDomain: ptr.To(maxPods)}
	}
	peerLimit := func(maxGroups int32, s *metav1.LabelSelector) scheduling.TopologyDistributionConstraint {
		return scheduling.TopologyDistributionConstraint{Key: "rack", MaxGroupsPerDomain: ptr.To(maxGroups), GroupSelector: s}
	}
	path := field.NewPath("spec", "schedulingConstraints", "distribution")

	tests := map[string]struct {
		topology     []scheduling.TopologyConstraint
		distribution []scheduling.TopologyDistributionConstraint
		// wantPodGroup and wantComposite are the errors for the same constraints on each kind.
		wantPodGroup  field.ErrorList
		wantComposite field.ErrorList
	}{
		"pod limit": {
			distribution:  []scheduling.TopologyDistributionConstraint{podLimit(1)},
			wantComposite: field.ErrorList{field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), "")},
		},
		"topology and pod limit": {
			topology:      []scheduling.TopologyConstraint{{Key: "zone"}},
			distribution:  []scheduling.TopologyDistributionConstraint{podLimit(1)},
			wantComposite: field.ErrorList{field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), "")},
		},
		"two pod limits": {
			distribution: []scheduling.TopologyDistributionConstraint{podLimit(1), podLimit(2)},
			wantPodGroup: field.ErrorList{field.Forbidden(path.Index(1).Child("maxPodsPerDomain"), "")},
			wantComposite: field.ErrorList{
				field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), ""),
				field.Forbidden(path.Index(1).Child("maxPodsPerDomain"), ""),
			},
		},
		"neither limit set": {
			distribution:  []scheduling.TopologyDistributionConstraint{{Key: "rack"}},
			wantPodGroup:  field.ErrorList{field.Required(path.Index(0), "")},
			wantComposite: field.ErrorList{field.Required(path.Index(0), "")},
		},
		"both limits set": {
			distribution:  []scheduling.TopologyDistributionConstraint{{Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1), MaxPodsPerDomain: ptr.To[int32](1)}},
			wantPodGroup:  field.ErrorList{field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), "")},
			wantComposite: field.ErrorList{field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), "")},
		},
		"both limits set with groupSelector": {
			distribution: []scheduling.TopologyDistributionConstraint{{
				Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1), MaxPodsPerDomain: ptr.To[int32](1), GroupSelector: selector,
			}},
			wantPodGroup:  field.ErrorList{field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), "")},
			wantComposite: field.ErrorList{field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), "")},
		},
		"groupSelector with maxPodsPerDomain": {
			distribution: []scheduling.TopologyDistributionConstraint{{Key: "rack", MaxPodsPerDomain: ptr.To[int32](1), GroupSelector: selector}},
			wantPodGroup: field.ErrorList{field.Forbidden(path.Index(0).Child("groupSelector"), "")},
			wantComposite: field.ErrorList{
				field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), ""),
				field.Forbidden(path.Index(0).Child("groupSelector"), ""),
			},
		},
		"groupSelector without a limit": {
			distribution: []scheduling.TopologyDistributionConstraint{{Key: "rack", GroupSelector: selector}},
			wantPodGroup: field.ErrorList{
				field.Required(path.Index(0), ""),
				field.Forbidden(path.Index(0).Child("groupSelector"), ""),
			},
			wantComposite: field.ErrorList{
				field.Required(path.Index(0), ""),
				field.Forbidden(path.Index(0).Child("groupSelector"), ""),
			},
		},
		"peer limit": {
			distribution: []scheduling.TopologyDistributionConstraint{peerLimit(1, selector)},
		},
		"topology and peer limit": {
			topology:     []scheduling.TopologyConstraint{{Key: "zone"}},
			distribution: []scheduling.TopologyDistributionConstraint{peerLimit(2, selector)},
		},
		// Only a child limit conflicts with co-location of the group on the same key.
		"topology and peer limit on the same key": {
			topology:     []scheduling.TopologyConstraint{{Key: "rack"}},
			distribution: []scheduling.TopologyDistributionConstraint{peerLimit(1, selector)},
		},
		// Without groupSelector this is a child limit, which a PodGroup can't have.
		"maxGroupsPerDomain without groupSelector": {
			distribution: []scheduling.TopologyDistributionConstraint{peerLimit(1, nil)},
			wantPodGroup: field.ErrorList{field.Required(path.Index(0).Child("groupSelector"), "")},
		},
		"peer limit with an invalid groupSelector": {
			distribution:  []scheduling.TopologyDistributionConstraint{peerLimit(1, &metav1.LabelSelector{MatchLabels: map[string]string{"not a key": "x"}})},
			wantPodGroup:  field.ErrorList{field.Invalid(path.Index(0).Child("groupSelector", "matchLabels"), nil, "")},
			wantComposite: field.ErrorList{field.Invalid(path.Index(0).Child("groupSelector", "matchLabels"), nil, "")},
		},
		"two peer limits": {
			distribution:  []scheduling.TopologyDistributionConstraint{peerLimit(1, selector), peerLimit(2, selector)},
			wantPodGroup:  field.ErrorList{field.Forbidden(path.Index(1).Child("groupSelector"), "")},
			wantComposite: field.ErrorList{field.Forbidden(path.Index(1).Child("groupSelector"), "")},
		},
		"pod limit and peer limit": {
			distribution:  []scheduling.TopologyDistributionConstraint{podLimit(1), peerLimit(1, selector)},
			wantComposite: field.ErrorList{field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), "")},
		},
		"child limit and peer limit": {
			distribution: []scheduling.TopologyDistributionConstraint{peerLimit(1, nil), peerLimit(1, selector)},
			wantPodGroup: field.ErrorList{field.Required(path.Index(0).Child("groupSelector"), "")},
		},
	}
	for name, tc := range tests {
		t.Run("PodGroup/"+name, func(t *testing.T) {
			pg := mkPodGroup(func(pg *scheduling.PodGroup) {
				pg.Spec.SchedulingConstraints = &scheduling.PodGroupSchedulingConstraints{Topology: tc.topology, Distribution: tc.distribution}
			})
			matchErrors(t, ValidatePodGroup(pg), tc.wantPodGroup)
		})
		t.Run("CompositePodGroup/"+name, func(t *testing.T) {
			cpg := mkCompositePodGroup(func(cpg *scheduling.CompositePodGroup) {
				cpg.Spec.SchedulingConstraints = &scheduling.CompositePodGroupSchedulingConstraints{Topology: tc.topology, Distribution: tc.distribution}
			})
			matchErrors(t, ValidateCompositePodGroup(cpg), tc.wantComposite)
		})
	}
}
