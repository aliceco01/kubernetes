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
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/apis/scheduling"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/utils/ptr"
)

func TestPodsAndPeersConstraints(t *testing.T) {
	zone := scheduling.TopologyConstraint{Key: "zone"}
	rackPods := scheduling.TopologyConstraint{Key: "rack", Scope: ptr.To(scheduling.TopologyConstraintScopePods), MaxPodsPerDomain: ptr.To[int32](1)}
	rackPeers := scheduling.TopologyConstraint{
		Key: "rack", Scope: ptr.To(scheduling.TopologyConstraintScopePeers), MaxGroupsPerDomain: ptr.To[int32](1),
		GroupSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "x"}},
	}
	specWith := func(constraints ...scheduling.TopologyConstraint) *scheduling.PodGroupSpec {
		return &scheduling.PodGroupSpec{
			SchedulingConstraints: &scheduling.PodGroupSchedulingConstraints{Topology: append([]scheduling.TopologyConstraint(nil), constraints...)},
		}
	}

	tests := map[string]struct {
		gate     bool
		old      *scheduling.PodGroupSpec
		obj      *scheduling.PodGroupSpec
		expected *scheduling.PodGroupSpec
	}{
		"gate on: Pods and Peers entries kept on create": {
			gate:     true,
			obj:      specWith(zone, rackPods, rackPeers),
			expected: specWith(zone, rackPods, rackPeers),
		},
		"gate off: Pods and Peers entries dropped as a whole on create": {
			obj:      specWith(zone, rackPods, rackPeers),
			expected: specWith(zone),
		},
		"gate off: entries kept on update when the old object has them": {
			old:      specWith(rackPods),
			obj:      specWith(rackPods),
			expected: specWith(rackPods),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
				features.GenericWorkload:                 true,
				features.TopologyAwareWorkloadScheduling: true,
				features.CompositePodGroup:               true,
				features.TopologyChildPlacement:          tc.gate,
			})
			dropDisabledTopologyChildPlacementFields(tc.obj, tc.old)
			if diff := cmp.Diff(tc.expected, tc.obj); diff != "" {
				t.Errorf("unexpected spec (-want,+got):\n%s", diff)
			}
		})
	}

	t.Run("warnings on create", func(t *testing.T) {
		podGroup := &scheduling.PodGroup{Spec: *specWith(zone, rackPods, rackPeers)}
		warnings := NewStrategy().WarningsOnCreate(genericapirequest.NewContext(), podGroup)
		if len(warnings) != 2 {
			t.Fatalf("expected 2 warnings, got %v", warnings)
		}
		if !strings.HasPrefix(warnings[0], "spec.schedulingConstraints.topology[1].scope: ") || !strings.Contains(warnings[0], `"Pods"`) {
			t.Errorf("unexpected warning for the Pods constraint: %s", warnings[0])
		}
		if !strings.HasPrefix(warnings[1], "spec.schedulingConstraints.topology[2].scope: ") || !strings.Contains(warnings[1], `"Peers"`) {
			t.Errorf("unexpected warning for the Peers constraint: %s", warnings[1])
		}
		if got := NewStrategy().WarningsOnCreate(genericapirequest.NewContext(), &scheduling.PodGroup{Spec: *specWith(zone)}); len(got) != 0 {
			t.Errorf("expected no warnings for a Self constraint, got %v", got)
		}
	})
}
