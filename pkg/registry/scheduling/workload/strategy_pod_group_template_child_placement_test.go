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

func TestDropDisabledTopologyChildPlacementPodGroupTemplateFields(t *testing.T) {
	zone := scheduling.TopologyConstraint{Key: "zone"}
	zoneSelf := scheduling.TopologyConstraint{Key: "zone", Scope: ptr.To(scheduling.TopologyConstraintScopeSelf)}

	// The workload has a top-level leaf template and one nested in a composite template.
	workloadWith := func(c scheduling.TopologyConstraint) *scheduling.Workload {
		leaf := func(name string) scheduling.PodGroupTemplate {
			return scheduling.PodGroupTemplate{
				Name:                  name,
				SchedulingConstraints: &scheduling.PodGroupSchedulingConstraints{Topology: []scheduling.TopologyConstraint{c}},
			}
		}
		return &scheduling.Workload{Spec: scheduling.WorkloadSpec{
			PodGroupTemplates: []scheduling.PodGroupTemplate{leaf("top")},
			CompositePodGroupTemplates: []scheduling.CompositePodGroupTemplate{{
				Name:              "root",
				PodGroupTemplates: []scheduling.PodGroupTemplate{leaf("nested")},
			}},
		}}
	}

	tests := map[string]struct {
		gate     bool
		old      *scheduling.Workload
		obj      *scheduling.Workload
		expected *scheduling.Workload
	}{
		"gate on: explicit Self scope kept on create": {
			gate:     true,
			obj:      workloadWith(zoneSelf),
			expected: workloadWith(zoneSelf),
		},
		"gate off: explicit Self scope cleared on create, key kept": {
			obj:      workloadWith(zoneSelf),
			expected: workloadWith(zone),
		},
		"gate off: kept on update when already in use": {
			old:      workloadWith(zoneSelf),
			obj:      workloadWith(zoneSelf),
			expected: workloadWith(zoneSelf),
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
			if diff := cmp.Diff(tc.expected.Spec, obj.Spec); diff != "" {
				t.Errorf("unexpected spec (-want,+got):\n%s", diff)
			}
		})
	}
}
