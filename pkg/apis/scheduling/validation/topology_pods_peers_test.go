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

// A missing type, an unknown type and a repeated type are rejected by declarative validation,
// which these tests do not run. They are covered in test/declarative_validation/scheduling.
func TestValidateTopologyPodsAndPeers(t *testing.T) {
	selector := &metav1.LabelSelector{MatchLabels: map[string]string{"app": "x"}}
	podLimit := func(maxPods int32) scheduling.PodGroupTopologySpreadConstraint {
		return scheduling.PodGroupTopologySpreadConstraint{Type: scheduling.PodGroupTopologySpreadPods, Key: "rack", MaxPodsPerDomain: ptr.To(maxPods)}
	}
	peerLimit := func(maxGroups int32, s *metav1.LabelSelector) scheduling.PodGroupTopologySpreadConstraint {
		return scheduling.PodGroupTopologySpreadConstraint{Type: scheduling.PodGroupTopologySpreadPeerGroups, Key: "rack", MaxGroupsPerDomain: ptr.To(maxGroups), GroupSelector: s}
	}
	path := field.NewPath("spec", "schedulingConstraints", "topologySpread")
	typePath := func(i int) *field.Path { return path.Index(i).Child("type") }

	tests := map[string]struct {
		topology       []scheduling.TopologyConstraint
		topologySpread []scheduling.PodGroupTopologySpreadConstraint
		// wantPodGroup and wantComposite are the errors for the same constraints on each kind.
		wantPodGroup  field.ErrorList
		wantComposite field.ErrorList
	}{
		"pod limit": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{podLimit(1)},
			wantComposite:  field.ErrorList{field.NotSupported[string](typePath(0), nil, nil)},
		},
		"topology and pod limit": {
			topology:       []scheduling.TopologyConstraint{{Key: "zone"}},
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{podLimit(1)},
			wantComposite:  field.ErrorList{field.NotSupported[string](typePath(0), nil, nil)},
		},
		"Pods without maxPodsPerDomain": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{{Type: scheduling.PodGroupTopologySpreadPods, Key: "rack"}},
			wantPodGroup:   field.ErrorList{field.Required(path.Index(0).Child("maxPodsPerDomain"), "")},
			wantComposite:  field.ErrorList{field.NotSupported[string](typePath(0), nil, nil)},
		},
		"Pods with maxGroupsPerDomain": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{{
				Type: scheduling.PodGroupTopologySpreadPods, Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1), MaxPodsPerDomain: ptr.To[int32](1),
			}},
			wantPodGroup:  field.ErrorList{field.Forbidden(path.Index(0).Child("maxGroupsPerDomain"), "")},
			wantComposite: field.ErrorList{field.NotSupported[string](typePath(0), nil, nil)},
		},
		"Pods with only maxGroupsPerDomain": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{{Type: scheduling.PodGroupTopologySpreadPods, Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1)}},
			wantPodGroup: field.ErrorList{
				field.Forbidden(path.Index(0).Child("maxGroupsPerDomain"), ""),
				field.Required(path.Index(0).Child("maxPodsPerDomain"), ""),
			},
			wantComposite: field.ErrorList{field.NotSupported[string](typePath(0), nil, nil)},
		},
		"Pods with groupSelector": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{{
				Type: scheduling.PodGroupTopologySpreadPods, Key: "rack", MaxPodsPerDomain: ptr.To[int32](1), GroupSelector: selector,
			}},
			wantPodGroup:  field.ErrorList{field.Forbidden(path.Index(0).Child("groupSelector"), "")},
			wantComposite: field.ErrorList{field.NotSupported[string](typePath(0), nil, nil)},
		},
		"Pods with an empty groupSelector": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{{
				Type: scheduling.PodGroupTopologySpreadPods, Key: "rack", MaxPodsPerDomain: ptr.To[int32](1), GroupSelector: &metav1.LabelSelector{},
			}},
			wantPodGroup:  field.ErrorList{field.Forbidden(path.Index(0).Child("groupSelector"), "")},
			wantComposite: field.ErrorList{field.NotSupported[string](typePath(0), nil, nil)},
		},
		"peer limit": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{peerLimit(1, selector)},
		},
		// An empty selector selects every group in the namespace.
		"peer limit with an empty groupSelector": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{peerLimit(1, &metav1.LabelSelector{})},
		},
		"PeerGroups without groupSelector": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{peerLimit(1, nil)},
			wantPodGroup:   field.ErrorList{field.Required(path.Index(0).Child("groupSelector"), "")},
			wantComposite:  field.ErrorList{field.Required(path.Index(0).Child("groupSelector"), "")},
		},
		"PeerGroups without maxGroupsPerDomain": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{{Type: scheduling.PodGroupTopologySpreadPeerGroups, Key: "rack", GroupSelector: selector}},
			wantPodGroup:   field.ErrorList{field.Required(path.Index(0).Child("maxGroupsPerDomain"), "")},
			wantComposite:  field.ErrorList{field.Required(path.Index(0).Child("maxGroupsPerDomain"), "")},
		},
		"PeerGroups with maxPodsPerDomain": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{{
				Type: scheduling.PodGroupTopologySpreadPeerGroups, Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1), MaxPodsPerDomain: ptr.To[int32](1), GroupSelector: selector,
			}},
			wantPodGroup:  field.ErrorList{field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), "")},
			wantComposite: field.ErrorList{field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), "")},
		},
		"PeerGroups with only maxPodsPerDomain": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{{Type: scheduling.PodGroupTopologySpreadPeerGroups, Key: "rack", MaxPodsPerDomain: ptr.To[int32](1)}},
			wantPodGroup: field.ErrorList{
				field.Required(path.Index(0).Child("maxGroupsPerDomain"), ""),
				field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), ""),
				field.Required(path.Index(0).Child("groupSelector"), ""),
			},
			wantComposite: field.ErrorList{
				field.Required(path.Index(0).Child("maxGroupsPerDomain"), ""),
				field.Forbidden(path.Index(0).Child("maxPodsPerDomain"), ""),
				field.Required(path.Index(0).Child("groupSelector"), ""),
			},
		},
		"topology and peer limit": {
			topology:       []scheduling.TopologyConstraint{{Key: "zone"}},
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{peerLimit(2, selector)},
		},
		// The topology constraint puts all pods of the group in one rack.
		"topology and pod limit on the same key": {
			topology:       []scheduling.TopologyConstraint{{Key: "rack"}},
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{podLimit(1)},
			wantPodGroup:   field.ErrorList{field.Invalid(path.Index(0).Child("key"), nil, "")},
			wantComposite:  field.ErrorList{field.NotSupported[string](typePath(0), nil, nil)},
		},
		// A peer limit counts other groups, so it does not conflict with co-location of the group on the same key.
		"topology and peer limit on the same key": {
			topology:       []scheduling.TopologyConstraint{{Key: "rack"}},
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{peerLimit(1, selector)},
		},
		"topology with pod limit and peer limit on the same key": {
			topology:       []scheduling.TopologyConstraint{{Key: "rack"}},
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{peerLimit(1, selector), podLimit(1)},
			wantPodGroup:   field.ErrorList{field.Invalid(path.Index(1).Child("key"), nil, "")},
			wantComposite:  field.ErrorList{field.NotSupported[string](typePath(1), nil, nil)},
		},
		"peer limit with an invalid groupSelector": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{peerLimit(1, &metav1.LabelSelector{MatchLabels: map[string]string{"not a key": "x"}})},
			wantPodGroup:   field.ErrorList{field.Invalid(path.Index(0).Child("groupSelector", "matchLabels"), nil, "")},
			wantComposite:  field.ErrorList{field.Invalid(path.Index(0).Child("groupSelector", "matchLabels"), nil, "")},
		},
		"pod limit and peer limit": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{podLimit(1), peerLimit(1, selector)},
			wantComposite:  field.ErrorList{field.NotSupported[string](typePath(0), nil, nil)},
		},
		// A PodGroup has no children.
		"child limit": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{childLimit("rack", 1)},
			wantPodGroup:   field.ErrorList{field.NotSupported[string](typePath(0), nil, nil)},
		},
		"child limit and peer limit": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{childLimit("rack", 1), peerLimit(1, selector)},
			wantPodGroup:   field.ErrorList{field.NotSupported[string](typePath(0), nil, nil)},
		},
		// The selector does not turn a child limit into a peer limit, empty or not.
		"ChildGroups with groupSelector": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{{
				Type: scheduling.PodGroupTopologySpreadChildGroups, Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1), GroupSelector: selector,
			}},
			wantPodGroup:  field.ErrorList{field.NotSupported[string](typePath(0), nil, nil)},
			wantComposite: field.ErrorList{field.Forbidden(path.Index(0).Child("groupSelector"), "")},
		},
		"ChildGroups with an empty groupSelector": {
			topologySpread: []scheduling.PodGroupTopologySpreadConstraint{{
				Type: scheduling.PodGroupTopologySpreadChildGroups, Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1), GroupSelector: &metav1.LabelSelector{},
			}},
			wantPodGroup:  field.ErrorList{field.NotSupported[string](typePath(0), nil, nil)},
			wantComposite: field.ErrorList{field.Forbidden(path.Index(0).Child("groupSelector"), "")},
		},
	}
	for name, tc := range tests {
		t.Run("PodGroup/"+name, func(t *testing.T) {
			pg := mkPodGroup(func(pg *scheduling.PodGroup) {
				pg.Spec.SchedulingConstraints = &scheduling.PodGroupSchedulingConstraints{Topology: tc.topology, TopologySpread: tc.topologySpread}
			})
			matchErrors(t, ValidatePodGroup(pg), tc.wantPodGroup)
		})
		t.Run("CompositePodGroup/"+name, func(t *testing.T) {
			cpg := mkCompositePodGroup(func(cpg *scheduling.CompositePodGroup) {
				cpg.Spec.SchedulingConstraints = &scheduling.CompositePodGroupSchedulingConstraints{Topology: tc.topology, TopologySpread: tc.topologySpread}
			})
			matchErrors(t, ValidateCompositePodGroup(cpg), tc.wantComposite)
		})
	}
}

func TestValidatePodGroupUpdateTopologySpread(t *testing.T) {
	selector := &metav1.LabelSelector{MatchLabels: map[string]string{"app": "x"}}
	podLimit := func(key string) scheduling.PodGroupTopologySpreadConstraint {
		return scheduling.PodGroupTopologySpreadConstraint{Type: scheduling.PodGroupTopologySpreadPods, Key: key, MaxPodsPerDomain: ptr.To[int32](1)}
	}
	peerLimit := scheduling.PodGroupTopologySpreadConstraint{Type: scheduling.PodGroupTopologySpreadPeerGroups, Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1), GroupSelector: selector}
	bothLimits := scheduling.PodGroupTopologySpreadConstraint{Type: scheduling.PodGroupTopologySpreadPods, Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1), MaxPodsPerDomain: ptr.To[int32](1)}
	// with returns a PodGroup with a topology constraint on "zone" and the given topologySpread.
	with := func(topologySpread ...scheduling.PodGroupTopologySpreadConstraint) *scheduling.PodGroup {
		return mkPodGroup(func(pg *scheduling.PodGroup) {
			pg.Spec.SchedulingConstraints = &scheduling.PodGroupSchedulingConstraints{
				Topology:       []scheduling.TopologyConstraint{{Key: "zone"}},
				TopologySpread: topologySpread,
			}
		})
	}
	labeled := func(pg *scheduling.PodGroup) *scheduling.PodGroup {
		pg.Labels = map[string]string{"foo": "bar"}
		return pg
	}
	path := field.NewPath("spec", "schedulingConstraints", "topologySpread")

	tests := map[string]struct {
		old    *scheduling.PodGroup
		update *scheduling.PodGroup
		want   field.ErrorList
	}{
		"changed to a valid value": {
			old:    with(podLimit("rack")),
			update: with(podLimit("rack"), peerLimit),
		},
		"changed to both limits in one entry": {
			old:    with(podLimit("rack")),
			update: with(bothLimits),
			want:   field.ErrorList{field.Forbidden(path.Index(0).Child("maxGroupsPerDomain"), "")},
		},
		"changed to a child limit": {
			old:    with(),
			update: with(childLimit("rack", 1)),
			want:   field.ErrorList{field.NotSupported[string](path.Index(0).Child("type"), nil, nil)},
		},
		"changed to a pod limit on the topology key": {
			old:    with(podLimit("rack")),
			update: with(podLimit("zone")),
			want:   field.ErrorList{field.Invalid(path.Index(0).Child("key"), nil, "")},
		},
		// A value stored before the validation existed must not block later updates.
		"invalid stored value left untouched": {
			old:    with(bothLimits, childLimit("rack", 1)),
			update: labeled(with(bothLimits, childLimit("rack", 1))),
		},
		"stored pod limit on the topology key left untouched": {
			old:    with(podLimit("zone")),
			update: labeled(with(podLimit("zone"))),
		},
		"metadata-only update": {
			old:    with(podLimit("rack"), peerLimit),
			update: labeled(with(podLimit("rack"), peerLimit)),
		},
		"constraints removed": {
			old: with(bothLimits),
			update: mkPodGroup(func(pg *scheduling.PodGroup) {
				pg.Spec.SchedulingConstraints = nil
			}),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			tc.old.ResourceVersion = "0"
			tc.update.ResourceVersion = "1"
			matchErrors(t, ValidatePodGroupUpdate(tc.update, tc.old), tc.want)
		})
	}
}
