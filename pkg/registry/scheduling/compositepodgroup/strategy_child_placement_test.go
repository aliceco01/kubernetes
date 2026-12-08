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

package compositepodgroup

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/apis/scheduling"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/utils/ptr"
)

func childrenConstraint(key string) scheduling.TopologyConstraint {
	return scheduling.TopologyConstraint{Key: key, Scope: ptr.To(scheduling.TopologyConstraintScopeChildren), MaxGroupsPerDomain: ptr.To[int32](1)}
}

func withTopology(constraints ...scheduling.TopologyConstraint) *scheduling.CompositePodGroup {
	result := cpg.DeepCopy()
	result.Spec.SchedulingConstraints = &scheduling.CompositePodGroupSchedulingConstraints{Topology: constraints}
	return result
}

func TestDropDisabledTopologyChildPlacementFields(t *testing.T) {
	ctx := genericapirequest.NewDefaultContext()
	tests := map[string]struct {
		gate     bool
		old      *scheduling.CompositePodGroup
		obj      *scheduling.CompositePodGroup
		expected *scheduling.CompositePodGroup
	}{
		"gate on: kept on create": {
			gate:     true,
			obj:      withTopology(scheduling.TopologyConstraint{Key: "zone"}, childrenConstraint("rack")),
			expected: withTopology(scheduling.TopologyConstraint{Key: "zone"}, childrenConstraint("rack")),
		},
		"gate off: Children entry dropped as a whole on create, never turned into Self": {
			obj:      withTopology(scheduling.TopologyConstraint{Key: "zone"}, childrenConstraint("rack")),
			expected: withTopology(scheduling.TopologyConstraint{Key: "zone"}),
		},
		"gate off: explicit Self scope cleared on create": {
			obj:      withTopology(scheduling.TopologyConstraint{Key: "zone", Scope: ptr.To(scheduling.TopologyConstraintScopeSelf)}),
			expected: withTopology(scheduling.TopologyConstraint{Key: "zone"}),
		},
		"gate off: kept on update when already in use": {
			old:      withTopology(scheduling.TopologyConstraint{Key: "zone"}, childrenConstraint("rack")),
			obj:      withTopology(scheduling.TopologyConstraint{Key: "zone"}, childrenConstraint("rack")),
			expected: withTopology(scheduling.TopologyConstraint{Key: "zone"}, childrenConstraint("rack")),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
				features.GenericWorkload:                 true,
				features.CompositePodGroup:               true,
				features.TopologyAwareWorkloadScheduling: true,
				features.TopologyChildPlacement:          tc.gate,
			})
			obj := tc.obj.DeepCopy()
			strategy := NewStrategy()
			if tc.old == nil {
				strategy.PrepareForCreate(ctx, obj)
			} else {
				strategy.PrepareForUpdate(ctx, obj, tc.old.DeepCopy())
			}
			if diff := cmp.Diff(tc.expected.Spec.SchedulingConstraints, obj.Spec.SchedulingConstraints); diff != "" {
				t.Errorf("unexpected scheduling constraints (-want,+got):\n%s", diff)
			}
		})
	}
}
