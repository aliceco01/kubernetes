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

func TestDropDisabledPodGroupTopologySpreadTemplateFields(t *testing.T) {
	childLimit := scheduling.PodGroupTopologySpreadConstraint{Type: scheduling.PodGroupTopologySpreadChildGroups, Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1)}
	// The workload has a root template and a nested one, both with a topology constraint
	// and the given topology spread constraints.
	workloadWith := func(topologySpread ...scheduling.PodGroupTopologySpreadConstraint) *scheduling.Workload {
		template := func(name string) scheduling.CompositePodGroupTemplate {
			return scheduling.CompositePodGroupTemplate{
				Name: name,
				SchedulingConstraints: &scheduling.CompositePodGroupSchedulingConstraints{
					Topology:       []scheduling.TopologyConstraint{{Key: "zone"}},
					TopologySpread: append([]scheduling.PodGroupTopologySpreadConstraint(nil), topologySpread...),
				},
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
			obj:      workloadWith(childLimit),
			expected: workloadWith(childLimit),
		},
		"gate off: topologySpread dropped on create at every level, topology kept": {
			obj:      workloadWith(childLimit),
			expected: workloadWith(),
		},
		"gate off: kept on update when already in use": {
			old:      workloadWith(childLimit),
			obj:      workloadWith(childLimit),
			expected: workloadWith(childLimit),
		},
		"gate off: dropped on update when the old template did not use it": {
			old:      workloadWith(),
			obj:      workloadWith(childLimit),
			expected: workloadWith(),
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
			dropDisabledWorkloadFields(obj, tc.old)
			if diff := cmp.Diff(tc.expected.Spec.CompositePodGroupTemplates, obj.Spec.CompositePodGroupTemplates); diff != "" {
				t.Errorf("unexpected templates (-want,+got):\n%s", diff)
			}
		})
	}
}
