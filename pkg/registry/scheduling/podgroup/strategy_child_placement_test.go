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

package podgroup

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/apis/scheduling"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/utils/ptr"
)

func TestDropDisabledTopologyChildPlacementFields(t *testing.T) {
	zone := scheduling.TopologyConstraint{Key: "zone"}
	zoneSelf := scheduling.TopologyConstraint{Key: "zone", Scope: ptr.To(scheduling.TopologyConstraintScopeSelf)}
	rackChildren := scheduling.TopologyConstraint{Key: "rack", Scope: ptr.To(scheduling.TopologyConstraintScopeChildren), MaxGroupsPerDomain: ptr.To[int32](1)}

	podGroupWith := func(constraints ...scheduling.TopologyConstraint) *scheduling.PodGroup {
		return &scheduling.PodGroup{Spec: scheduling.PodGroupSpec{
			SchedulingConstraints: &scheduling.PodGroupSchedulingConstraints{Topology: append([]scheduling.TopologyConstraint(nil), constraints...)},
		}}
	}

	tests := map[string]struct {
		gate     bool
		old      *scheduling.PodGroup
		obj      *scheduling.PodGroup
		expected *scheduling.PodGroup
	}{
		"gate on: explicit Self scope kept on create": {
			gate:     true,
			obj:      podGroupWith(zoneSelf),
			expected: podGroupWith(zoneSelf),
		},
		"gate off: explicit Self scope cleared on create, key kept": {
			obj:      podGroupWith(zoneSelf),
			expected: podGroupWith(zone),
		},
		"gate off: Children entry dropped as a whole on create": {
			obj:      podGroupWith(zone, rackChildren),
			expected: podGroupWith(zone),
		},
		"gate off: kept on update when already in use": {
			old:      podGroupWith(zoneSelf),
			obj:      podGroupWith(zoneSelf),
			expected: podGroupWith(zoneSelf),
		},
		"gate off: cleared on update when the old object did not use it": {
			old:      podGroupWith(zone),
			obj:      podGroupWith(zoneSelf),
			expected: podGroupWith(zone),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
				features.GenericWorkload:                 true,
				features.TopologyAwareWorkloadScheduling: true,
				features.CompositePodGroup:               tc.gate,
				features.TopologyChildPlacement:          tc.gate,
			})
			obj := tc.obj.DeepCopy()
			dropDisabledPodGroupFields(obj, tc.old)
			if diff := cmp.Diff(tc.expected.Spec.SchedulingConstraints, obj.Spec.SchedulingConstraints); diff != "" {
				t.Errorf("unexpected scheduling constraints (-want,+got):\n%s", diff)
			}
		})
	}
}
