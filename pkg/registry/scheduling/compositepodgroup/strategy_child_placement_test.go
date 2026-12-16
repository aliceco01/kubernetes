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

func childLimit(key string) scheduling.PodGroupTopologySpreadConstraint {
	return scheduling.PodGroupTopologySpreadConstraint{Type: scheduling.PodGroupTopologySpreadChildGroups, Key: key, MaxGroupsPerDomain: ptr.To[int32](1)}
}

func withConstraints(topologyKey string, topologySpread ...scheduling.PodGroupTopologySpreadConstraint) *scheduling.CompositePodGroup {
	result := cpg.DeepCopy()
	result.Spec.SchedulingConstraints = &scheduling.CompositePodGroupSchedulingConstraints{
		Topology:       []scheduling.TopologyConstraint{{Key: topologyKey}},
		TopologySpread: topologySpread,
	}
	return result
}

func TestDropDisabledPodGroupTopologySpreadFields(t *testing.T) {
	ctx := genericapirequest.NewDefaultContext()
	tests := map[string]struct {
		gate     bool
		old      *scheduling.CompositePodGroup
		obj      *scheduling.CompositePodGroup
		expected *scheduling.CompositePodGroup
	}{
		"gate on: kept on create": {
			gate:     true,
			obj:      withConstraints("zone", childLimit("rack")),
			expected: withConstraints("zone", childLimit("rack")),
		},
		"gate off: topologySpread dropped on create, topology kept": {
			obj:      withConstraints("zone", childLimit("rack")),
			expected: withConstraints("zone"),
		},
		"gate off: kept on update when already in use": {
			old:      withConstraints("zone", childLimit("rack")),
			obj:      withConstraints("zone", childLimit("rack")),
			expected: withConstraints("zone", childLimit("rack")),
		},
		"gate off: dropped on update when the old object did not use it": {
			old:      withConstraints("zone"),
			obj:      withConstraints("zone", childLimit("rack")),
			expected: withConstraints("zone"),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
				features.GenericWorkload:                 true,
				features.CompositePodGroup:               true,
				features.TopologyAwareWorkloadScheduling: true,
				features.PodGroupTopologySpread:          tc.gate,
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
