/*
Copyright 2025 The Kubernetes Authors.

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

package workload

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/apis/scheduling"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/utils/ptr"
)

func TestDropDisabledTopologyChildPlacementTemplateFields(t *testing.T) {
	children := scheduling.TopologyConstraint{Key: "rack", Scope: ptr.To(scheduling.TopologyConstraintScopeChildren), MaxGroupsPerDomain: ptr.To[int32](1)}
	zone := scheduling.TopologyConstraint{Key: "zone"}

	// The workload has a root template and a nested one, both with the given constraints.
	workloadWith := func(constraints ...scheduling.TopologyConstraint) *scheduling.Workload {
		template := func(name string) scheduling.CompositePodGroupTemplate {
			return scheduling.CompositePodGroupTemplate{
				Name:                  name,
				SchedulingConstraints: &scheduling.CompositePodGroupSchedulingConstraints{Topology: append([]scheduling.TopologyConstraint(nil), constraints...)},
			}
		}
		root := template("root")
		root.CompositePodGroupTemplates = []scheduling.CompositePodGroupTemplate{template("nested")}
		return &scheduling.Workload{Spec: scheduling.WorkloadSpec{CompositePodGroupTemplates: []scheduling.CompositePodGroupTemplate{root}}}
	}

	tests := map[string]struct {
		gate     bool
		old      *scheduling.Workload
		obj      *scheduling.Workload
		expected *scheduling.Workload
	}{
		"gate on: kept on create": {
			gate:     true,
			obj:      workloadWith(zone, children),
			expected: workloadWith(zone, children),
		},
		"gate off: Children entry dropped as a whole on create, at every level": {
			obj:      workloadWith(zone, children),
			expected: workloadWith(zone),
		},
		"gate off: explicit Self scope cleared on create": {
			obj:      workloadWith(scheduling.TopologyConstraint{Key: "zone", Scope: ptr.To(scheduling.TopologyConstraintScopeSelf)}),
			expected: workloadWith(zone),
		},
		"gate off: kept on update when already in use": {
			old:      workloadWith(zone, children),
			obj:      workloadWith(zone, children),
			expected: workloadWith(zone, children),
		},
		"gate off: dropped on update when the old template did not use it": {
			old:      workloadWith(zone),
			obj:      workloadWith(zone, children),
			expected: workloadWith(zone),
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
			dropDisabledWorkloadFields(obj, tc.old)
			if diff := cmp.Diff(tc.expected.Spec.CompositePodGroupTemplates, obj.Spec.CompositePodGroupTemplates); diff != "" {
				t.Errorf("unexpected templates (-want,+got):\n%s", diff)
			}
		})
	}
}
