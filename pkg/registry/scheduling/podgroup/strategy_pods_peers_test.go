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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/apis/scheduling"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/utils/ptr"
)

func TestPodsAndPeersConstraints(t *testing.T) {
	rackPods := scheduling.PodGroupTopologySpreadConstraint{Type: scheduling.PodGroupTopologySpreadPods, Key: "rack", MaxPodsPerDomain: ptr.To[int32](1)}
	rackPeers := scheduling.PodGroupTopologySpreadConstraint{
		Type: scheduling.PodGroupTopologySpreadPeerGroups,
		Key:  "rack", MaxGroupsPerDomain: ptr.To[int32](1),
		GroupSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "x"}},
	}
	specWith := func(topologySpread ...scheduling.PodGroupTopologySpreadConstraint) *scheduling.PodGroupSpec {
		return &scheduling.PodGroupSpec{
			SchedulingConstraints: &scheduling.PodGroupSchedulingConstraints{
				Topology:       []scheduling.TopologyConstraint{{Key: "zone"}},
				TopologySpread: append([]scheduling.PodGroupTopologySpreadConstraint(nil), topologySpread...),
			},
		}
	}

	tests := map[string]struct {
		gate     bool
		old      *scheduling.PodGroupSpec
		obj      *scheduling.PodGroupSpec
		expected *scheduling.PodGroupSpec
	}{
		"gate on: pod and peer limits kept on create": {
			gate:     true,
			obj:      specWith(rackPods, rackPeers),
			expected: specWith(rackPods, rackPeers),
		},
		"gate off: pod and peer limits dropped on create, topology kept": {
			obj:      specWith(rackPods, rackPeers),
			expected: specWith(),
		},
		// The whole list is kept, including a constraint the old object did not have.
		"gate off: limits kept on update when the old object has one": {
			old:      specWith(rackPods),
			obj:      specWith(rackPods, rackPeers),
			expected: specWith(rackPods, rackPeers),
		},
		"gate off: limits dropped on update when the old object has none": {
			old:      specWith(),
			obj:      specWith(rackPods, rackPeers),
			expected: specWith(),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
				features.GenericWorkload:                 true,
				features.TopologyAwareWorkloadScheduling: true,
				features.CompositePodGroup:               true,
				features.PodGroupTopologySpread:          tc.gate,
			})
			dropDisabledPodGroupTopologySpreadFields(tc.obj, tc.old)
			if diff := cmp.Diff(tc.expected, tc.obj); diff != "" {
				t.Errorf("unexpected spec (-want,+got):\n%s", diff)
			}
		})
	}
}
