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
	"testing"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/features"
	schedulerutils "k8s.io/kubernetes/test/integration/scheduler"
	stepsframework "k8s.io/kubernetes/test/integration/scheduler/podgroup/stepsframework"
	testutils "k8s.io/kubernetes/test/integration/util"
)

// TestCPGChildPlacementAfterSchedulerRestart deletes a child PodGroup, without its protection
// finalizer, while no scheduler runs and its pod stays on rack-1. A scheduler that starts
// afterwards never sees the object, and still has to keep the sibling out of rack-1.
func TestCPGChildPlacementAfterSchedulerRestart(t *testing.T) {
	featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
		features.CompositePodGroup:               true,
		features.GenericWorkload:                 true,
		features.TopologyAwareWorkloadScheduling: true,
		features.TopologyChildPlacement:          true,
	})
	serverCtx := testutils.InitTestAPIServer(t, "cpg-restart", nil)
	ns := serverCtx.Namespace()

	startScheduler := func() *schedulerutils.TestContext {
		testCtx := schedulerutils.InitTestSchedulerWithOptions(t, serverCtx, 0)
		schedulerutils.SyncSchedulerInformerFactory(testCtx)
		go testCtx.Scheduler.Run(testCtx.SchedulerCtx)
		return testCtx
	}

	first := startScheduler()
	if err := stepsframework.RunSteps(first, t, ns, []stepsframework.Step{
		{
			Name:        "Create rack-1, the only rack, with 4 CPU",
			CreateNodes: []*v1.Node{makeNodeWithCPU("node-r1", "rack-1", "zone-1", "4")},
		},
		{
			Name:                    "Create the root CompositePodGroup object (Basic, at most one child per rack)",
			CreateCompositePodGroup: withChildrenConstraint(makeBasicCompositePodGroup("cpg-root", "", ""), "rack", 1),
		},
		{
			Name:           "Create child PodGroup pg-old (Gang with minCount=1, Parent=cpg-root)",
			CreatePodGroup: makeGangPodGroupWithParent("pg-old", "cpg-root", "", 1),
		},
		{
			Name:       "Create the pg-old pod of 1 CPU",
			CreatePods: []*v1.Pod{makePod("p-old", "pg-old")},
		},
		{
			Name:                 "Verify pg-old is scheduled on rack-1",
			WaitForPodsScheduled: []string{"p-old"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	first.SchedulerCloseFn()

	// The object goes away while no scheduler watches. Its pod keeps running on rack-1.
	podGroups := serverCtx.Client().SchedulingV1beta1().PodGroups(ns)
	if _, err := podGroups.Patch(serverCtx, "pg-old", types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{}); err != nil {
		t.Fatalf("clearing finalizers of pg-old: %v", err)
	}
	if err := podGroups.Delete(serverCtx, "pg-old", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("deleting pg-old: %v", err)
	}

	second := startScheduler()
	if err := stepsframework.RunSteps(second, t, ns, []stepsframework.Step{
		{
			Name:           "Create child PodGroup pg-new (Gang with minCount=1, Parent=cpg-root)",
			CreatePodGroup: makeGangPodGroupWithParent("pg-new", "cpg-root", "", 1),
		},
		{
			Name:       "Create the pg-new pod of 1 CPU, which fits on rack-1",
			CreatePods: []*v1.Pod{makePod("p-new", "pg-new")},
		},
		{
			Name:                     "Verify pg-new is not scheduled: the pod of the deleted child holds rack-1",
			WaitForPodsUnschedulable: []string{"p-new"},
		},
		{
			Name:        "Add rack-2 with 4 CPU",
			CreateNodes: []*v1.Node{makeNodeWithCPU("node-r2", "rack-2", "zone-1", "4")},
		},
		{
			Name:                 "Verify the pending pg-new pod is scheduled",
			WaitForPodsScheduled: []string{"p-new"},
		},
		{
			Name:              "Verify pg-new is on rack-2",
			VerifyAssignments: &stepsframework.VerifyAssignments{Pods: []string{"p-new"}, Nodes: sets.New("node-r2")},
		},
	}); err != nil {
		t.Fatal(err)
	}
}
