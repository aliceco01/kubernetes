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

func TestDropDisabledPodGroupTopologySpreadPodGroupTemplateFields(t *testing.T) {
	podLimit := scheduling.PodGroupTopologySpreadConstraint{Type: scheduling.PodGroupTopologySpreadPods, Key: "rack", MaxPodsPerDomain: ptr.To[int32](1)}
	// The workload has a top-level leaf template and one nested in a composite template,
	// both with a topology constraint and the given topology spread constraints.
	workloadWith := func(topologySpread ...scheduling.PodGroupTopologySpreadConstraint) *scheduling.Workload {
		leaf := func(name string) scheduling.PodGroupTemplate {
			return scheduling.PodGroupTemplate{
				Name: name,
				SchedulingConstraints: &scheduling.PodGroupSchedulingConstraints{
					Topology:       []scheduling.TopologyConstraint{{Key: "zone"}},
					TopologySpread: append([]scheduling.PodGroupTopologySpreadConstraint(nil), topologySpread...),
				},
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
		"gate on: kept on create": {
			gate:     true,
			obj:      workloadWith(podLimit),
			expected: workloadWith(podLimit),
		},
		"gate off: topologySpread dropped on create, topology kept": {
			obj:      workloadWith(podLimit),
			expected: workloadWith(),
		},
		"gate off: kept on update when already in use": {
			old:      workloadWith(podLimit),
			obj:      workloadWith(podLimit),
			expected: workloadWith(podLimit),
		},
		"gate off: dropped on update when the old template did not use it": {
			old:      workloadWith(),
			obj:      workloadWith(podLimit),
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
			if diff := cmp.Diff(tc.expected.Spec, obj.Spec); diff != "" {
				t.Errorf("unexpected spec (-want,+got):\n%s", diff)
			}
		})
	}
}
