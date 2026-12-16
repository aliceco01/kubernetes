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
	"context"
	"slices"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/wait"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/scheduler"
	schedulerutils "k8s.io/kubernetes/test/integration/scheduler"
	stepsframework "k8s.io/kubernetes/test/integration/scheduler/podgroup/stepsframework"
)

// TestPeerLimitDeletedChildIsPartOfItsTree deletes a child PodGroup of a CompositePodGroup
// that has a peer limit, while the pod of the child keeps running. The labels of the child
// are gone with its object, so it counts for every selector. It must still not count against
// the tree it is part of: a new child of the tree joins it in its rack. A group outside the
// tree that selects it stays out of that rack.
func TestPeerLimitDeletedChildIsPartOfItsTree(t *testing.T) {
	featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
		features.CompositePodGroup:               true,
		features.GenericWorkload:                 true,
		features.TopologyAwareWorkloadScheduling: true,
		features.PodGroupTopologySpread:          true,
	})
	testCtx := schedulerutils.InitTestSchedulerWithNS(t, "pg-peers-detached-child",
		scheduler.WithPodMaxBackoffSeconds(0),
		scheduler.WithPodInitialBackoffSeconds(0),
	)
	ns := testCtx.Namespace()

	if err := stepsframework.RunSteps(testCtx, t, ns, []stepsframework.Step{
		{Name: "Create 2 racks with 4 CPU each", CreateNodes: []*v1.Node{
			makeNodeWithCPU("node-r1", "rack-1", "zone-1", "4"),
			makeNodeWithCPU("node-r2", "rack-2", "zone-1", "4"),
		}},
		{
			Name:                    "Create the tree, exclusive against groups labeled x",
			CreateCompositePodGroup: withCompositeTopologySpread(makeBasicCompositePodGroup("tree", "", ""), peerLimit("rack", 1, "x")),
		},
		{Name: "Create child leaf-old of the tree", CreatePodGroup: makeGangPodGroupWithParent("leaf-old", "tree", "", 1)},
		{Name: "Create the pod of leaf-old", CreatePods: []*v1.Pod{makePod("old-0", "leaf-old")}},
		{Name: "Verify leaf-old is scheduled", WaitForPodsScheduled: []string{"old-0"}},
	}); err != nil {
		t.Fatal(err)
	}
	old, err := testCtx.Client().CoreV1().Pods(ns).Get(testCtx, "old-0", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	treeNode := old.Spec.NodeName
	otherNode := "node-r1"
	if treeNode == otherNode {
		otherNode = "node-r2"
	}

	podGroups := testCtx.Client().SchedulingV1beta1().PodGroups(ns)
	if _, err := podGroups.Patch(testCtx, "leaf-old", types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{}); err != nil {
		t.Fatalf("clearing finalizers of leaf-old: %v", err)
	}
	if err := podGroups.Delete(testCtx, "leaf-old", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("deleting leaf-old: %v", err)
	}
	oldKey := fwk.PodGroupKey(ns, "leaf-old")
	if err := wait.PollUntilContextTimeout(testCtx, 10*time.Millisecond, wait.ForeverTestTimeout, true, func(context.Context) (bool, error) {
		return slices.Contains(testCtx.Scheduler.Cache.PodGroupStates().ListWithoutObject(ns), oldKey), nil
	}); err != nil {
		t.Fatalf("waiting for the scheduler to see leaf-old deleted while its pod runs: %v", err)
	}

	if err := stepsframework.RunSteps(testCtx, t, ns, []stepsframework.Step{
		{Name: "Create child leaf-new of the tree", CreatePodGroup: makeGangPodGroupWithParent("leaf-new", "tree", "", 1)},
		{Name: "Create the pod of leaf-new", CreatePods: []*v1.Pod{makePod("new-0", "leaf-new")}},
		{Name: "Verify leaf-new is scheduled", WaitForPodsScheduled: []string{"new-0"}},
		{
			Name:              "Verify leaf-new is in the rack of the tree: the deleted child does not count against its own tree",
			VerifyAssignments: &stepsframework.VerifyAssignments{Pods: []string{"new-0"}, Nodes: sets.New(treeNode)},
		},
		{Name: "Create group outside, exclusive against groups labeled x", CreatePodGroup: withTopologySpread(rootGang("outside", "", 1), peerLimit("rack", 1, "x"))},
		{Name: "Create the pod of outside", CreatePods: []*v1.Pod{makePod("out-0", "outside")}},
		{Name: "Verify outside is scheduled", WaitForPodsScheduled: []string{"out-0"}},
		{
			Name:              "Verify outside is in the other rack: the deleted child counts for its selector",
			VerifyAssignments: &stepsframework.VerifyAssignments{Pods: []string{"out-0"}, Nodes: sets.New(otherNode)},
		},
	}); err != nil {
		t.Fatal(err)
	}
}
