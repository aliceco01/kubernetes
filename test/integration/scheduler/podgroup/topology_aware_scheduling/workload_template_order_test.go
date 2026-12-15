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

package topologyawarescheduling

import (
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"

	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/features"
	testutils "k8s.io/kubernetes/test/integration/util"
	"k8s.io/utils/ptr"
)

// TestWorkloadTemplatesReorderedWithGateDisabled checks that an update which only lists the
// PodGroupTemplates of a Workload in another order keeps the distribution constraints that
// were stored while PodGroupTopologyDistribution was enabled.
func TestWorkloadTemplatesReorderedWithGateDisabled(t *testing.T) {
	featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
		features.GenericWorkload:                 true,
		features.TopologyAwareWorkloadScheduling: true,
		features.CompositePodGroup:               true,
		features.PodGroupTopologyDistribution:    true,
	})
	tCtx := testutils.InitTestAPIServer(t, "workload-template-order", nil)
	workloads := tCtx.Client().SchedulingV1beta1().Workloads(tCtx.Namespace())

	template := func(name string) schedulingv1beta1.PodGroupTemplate {
		return schedulingv1beta1.PodGroupTemplate{
			Name:             name,
			SchedulingPolicy: schedulingv1beta1.PodGroupSchedulingPolicy{Gang: &schedulingv1beta1.GangSchedulingPolicy{MinCount: 2}},
		}
	}
	limited := template("a")
	limited.SchedulingConstraints = &schedulingv1beta1.PodGroupSchedulingConstraints{
		Distribution: []schedulingv1beta1.TopologyDistributionConstraint{
			{Type: schedulingv1beta1.TopologyDistributionPods, Key: "rack", MaxPodsPerDomain: ptr.To[int32](1)},
		},
	}
	created, err := workloads.Create(tCtx, &schedulingv1beta1.Workload{
		ObjectMeta: metav1.ObjectMeta{Name: "w"},
		Spec:       schedulingv1beta1.WorkloadSpec{PodGroupTemplates: []schedulingv1beta1.PodGroupTemplate{limited, template("b")}},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("creating the Workload: %v", err)
	}

	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.PodGroupTopologyDistribution, false)

	update := created.DeepCopy()
	slices.Reverse(update.Spec.PodGroupTemplates)
	if _, err := workloads.Update(tCtx, update, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("updating the Workload with its templates in another order: %v", err)
	}
	got, err := workloads.Get(tCtx, "w", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	byName := func(w *schedulingv1beta1.Workload) map[string]schedulingv1beta1.PodGroupTemplate {
		templates := make(map[string]schedulingv1beta1.PodGroupTemplate)
		for _, template := range w.Spec.PodGroupTemplates {
			templates[template.Name] = template
		}
		return templates
	}
	if diff := cmp.Diff(byName(created), byName(got)); diff != "" {
		t.Errorf("the templates changed (-created,+got):\n%s", diff)
	}
}
