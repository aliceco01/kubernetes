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

// podGroupTemplates is a map keyed by name, so an update may list the templates in another
// order. With a gate disabled, a template keeps a gated field when the stored template of
// the same name has it, wherever the two are in their lists.
func TestDropDisabledPodGroupTemplateFieldsOfReorderedTemplates(t *testing.T) {
	gang := scheduling.PodGroupSchedulingPolicy{Gang: &scheduling.GangSchedulingPolicy{MinCount: 5}}
	plain := func(name string) scheduling.PodGroupTemplate {
		return scheduling.PodGroupTemplate{Name: name, SchedulingPolicy: gang}
	}
	withTopology := func(name string) scheduling.PodGroupTemplate {
		template := plain(name)
		template.SchedulingConstraints = &scheduling.PodGroupSchedulingConstraints{
			Topology: []scheduling.TopologyConstraint{{Key: "zone"}},
		}
		return template
	}
	withTopologySpread := func(name string) scheduling.PodGroupTemplate {
		template := withTopology(name)
		template.SchedulingConstraints.TopologySpread = []scheduling.PodGroupTopologySpreadConstraint{
			{Type: scheduling.PodGroupTopologySpreadPods, Key: "rack", MaxPodsPerDomain: ptr.To[int32](1)},
		}
		return template
	}
	withClaims := func(name string) scheduling.PodGroupTemplate {
		template := plain(name)
		template.ResourceClaims = []scheduling.PodGroupResourceClaim{{Name: "claim", ResourceClaimName: ptr.To("resource-claim")}}
		return template
	}

	tests := map[string]struct {
		// gates are the feature gates of the test. The gate of the field is disabled.
		gates featuregatetesting.FeatureOverrides
		// with returns a template that uses the gated field, without one that does not
		// and is what dropping the field from with leaves.
		with, without func(name string) scheduling.PodGroupTemplate
	}{
		"schedulingConstraints": {
			gates: featuregatetesting.FeatureOverrides{
				features.TopologyAwareWorkloadScheduling: false,
				features.PodGroupTopologySpread:          false,
			},
			with:    withTopology,
			without: plain,
		},
		"topologySpread": {
			gates: featuregatetesting.FeatureOverrides{
				features.TopologyAwareWorkloadScheduling: true,
				features.PodGroupTopologySpread:          false,
			},
			with:    withTopologySpread,
			without: withTopology,
		},
		"resourceClaims": {
			gates: featuregatetesting.FeatureOverrides{
				features.TopologyAwareWorkloadScheduling: true,
				features.DRAWorkloadResourceClaims:       false,
			},
			with:    withClaims,
			without: plain,
		},
	}
	for name, tc := range tests {
		// nest puts the templates at the top of the Workload or under a CompositePodGroupTemplate.
		for nesting, nest := range map[string]func(templates ...scheduling.PodGroupTemplate) *scheduling.Workload{
			"top level": func(templates ...scheduling.PodGroupTemplate) *scheduling.Workload {
				w := workload.DeepCopy()
				w.ResourceVersion = "1"
				w.Spec.PodGroupTemplates = templates
				return w
			},
			"under a CompositePodGroupTemplate": func(templates ...scheduling.PodGroupTemplate) *scheduling.Workload {
				w := workload.DeepCopy()
				w.ResourceVersion = "1"
				w.Spec.PodGroupTemplates = nil
				w.Spec.CompositePodGroupTemplates = []scheduling.CompositePodGroupTemplate{{
					Name:              "composite",
					SchedulingPolicy:  scheduling.CompositePodGroupSchedulingPolicy{Basic: &scheduling.CompositeBasicSchedulingPolicy{}},
					PodGroupTemplates: templates,
				}}
				return w
			},
		} {
			t.Run(name+"/"+nesting, func(t *testing.T) {
				gates := featuregatetesting.FeatureOverrides{
					features.GenericWorkload: true,
					// CompositePodGroup depends on TopologyAwareWorkloadScheduling. With it disabled,
					// the stored CompositePodGroupTemplates are kept because they are in use.
					features.CompositePodGroup: tc.gates[features.TopologyAwareWorkloadScheduling],
				}
				for gate, enabled := range tc.gates {
					gates[gate] = enabled
				}
				featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, gates)

				t.Run("reordered and otherwise unchanged", func(t *testing.T) {
					stored := nest(tc.with("a"), tc.without("b"))
					update := nest(tc.without("b"), tc.with("a"))
					want := update.DeepCopy()

					dropDisabledWorkloadFields(update, stored)
					if diff := cmp.Diff(want, update); diff != "" {
						t.Errorf("the update changed (-want,+got):\n%s", diff)
					}
				})

				t.Run("reordered and set on a template that did not have it", func(t *testing.T) {
					stored := nest(tc.with("a"), tc.without("b"))
					update := nest(tc.with("b"), tc.with("a"))
					want := nest(tc.without("b"), tc.with("a"))

					dropDisabledWorkloadFields(update, stored)
					if diff := cmp.Diff(want, update); diff != "" {
						t.Errorf("unexpected update (-want,+got):\n%s", diff)
					}
				})
			})
		}
	}
}
