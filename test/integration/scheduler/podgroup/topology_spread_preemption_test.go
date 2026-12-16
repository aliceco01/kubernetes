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
	"context"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/wait"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/scheduler"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
	schedulerutils "k8s.io/kubernetes/test/integration/scheduler"
	stepsframework "k8s.io/kubernetes/test/integration/scheduler/podgroup/stepsframework"
	"k8s.io/utils/ptr"
)

const podLimitTestPriority = int32(100)

func podLimitTestNode(name, zone, cpu string) *v1.Node {
	return st.MakeNode().Name(name).Label("zone", zone).Capacity(map[v1.ResourceName]string{v1.ResourceCPU: cpu}).Obj()
}

// podLimitTestGroupPod returns a pending pod of a pod group that requests 1 CPU.
func podLimitTestGroupPod(name, podGroup string) *v1.Pod {
	return st.MakePod().Name(name).Req(map[v1.ResourceName]string{v1.ResourceCPU: "1"}).Container("image").
		PodGroupName(podGroup).Priority(podLimitTestPriority).ZeroTerminationGracePeriod().Obj()
}

// podLimitTestAssignedPod returns a pod without a group that runs on a node and uses 1 CPU.
func podLimitTestAssignedPod(name, node string, priority int32) *v1.Pod {
	return st.MakePod().Name(name).Node(node).Req(map[v1.ResourceName]string{v1.ResourceCPU: "1"}).Container("image").
		Priority(priority).ZeroTerminationGracePeriod().Obj()
}

// withPodLimitPerZone sets a limit of one pod of the group per zone.
func withPodLimitPerZone(pg *schedulingv1beta1.PodGroup) *schedulingv1beta1.PodGroup {
	pg.Spec.SchedulingConstraints = &schedulingv1beta1.PodGroupSchedulingConstraints{
		TopologySpread: []schedulingv1beta1.PodGroupTopologySpreadConstraint{{Type: schedulingv1beta1.PodGroupTopologySpreadPods, Key: "zone", MaxPodsPerDomain: ptr.To[int32](1)}},
	}
	return pg
}

func podLimitTestBasicGroup(name string) *schedulingv1beta1.PodGroup {
	return st.MakePodGroup().Name(name).WorkloadRef("workload", "pg").BasicPolicy().Priority(podLimitTestPriority).Obj()
}

func podLimitTestGang(name string, minCount int32) *schedulingv1beta1.PodGroup {
	return st.MakePodGroup().Name(name).WorkloadRef("workload", "pg").MinCount(minCount).Priority(podLimitTestPriority).Obj()
}

// TestPodLimitPreemption checks that preemption for a pod group with a limit of one pod per zone
// evicts pods only where the group may get a pod: lower priority pods outside the group in a zone
// that already has a pod of the group are not evicted, because removing them does not open the zone.
func TestPodLimitPreemption(t *testing.T) {
	// Zone a has a pod of group g and a pod with the lowest priority, which is the cheapest victim.
	// g2 does not fit on any node without preemption.
	oneScheduledPodSteps := func(pg *schedulingv1beta1.PodGroup, zoneBPod *v1.Pod) []stepsframework.Step {
		steps := []stepsframework.Step{
			{Name: "Create node-a in zone-a with 2 CPU", CreateNodes: []*v1.Node{podLimitTestNode("node-a", "zone-a", "2")}},
		}
		if zoneBPod != nil {
			steps = append(steps,
				stepsframework.Step{Name: "Create node-b in zone-b with 1 CPU", CreateNodes: []*v1.Node{podLimitTestNode("node-b", "zone-b", "1")}},
				stepsframework.Step{Name: "Fill node-b", CreatePods: []*v1.Pod{zoneBPod}},
			)
		}
		return append(steps,
			stepsframework.Step{Name: "Create group g", CreatePodGroup: pg},
			stepsframework.Step{Name: "Create g1", CreatePods: []*v1.Pod{podLimitTestGroupPod("g1", "g")}},
			stepsframework.Step{Name: "Verify g1 is scheduled", WaitForPodsScheduled: []string{"g1"}},
			stepsframework.Step{Name: "Verify g1 is on node-a", VerifyAssignments: &stepsframework.VerifyAssignments{Pods: []string{"g1"}, Nodes: sets.New("node-a")}},
			stepsframework.Step{Name: "Fill node-a with a pod of priority 10", CreatePods: []*v1.Pod{podLimitTestAssignedPod("low-a", "node-a", 10)}},
			stepsframework.Step{Name: "Create g2", CreatePods: []*v1.Pod{podLimitTestGroupPod("g2", "g")}},
		)
	}

	tests := []struct {
		name         string
		gateDisabled bool
		steps        []stepsframework.Step
		// wantNodes is the node of each scheduled pod.
		wantNodes map[string]string
		// wantPending are pods that stay unschedulable, without a nominated node.
		wantPending []string
		// wantRemoved are pods that preemption evicts.
		wantRemoved []string
		// wantKept are pods that are not evicted.
		wantKept []string
		// wantOnePerZone are pods of which no two may share a zone.
		wantOnePerZone []string
	}{
		{
			name:        "the pod is evicted in the other zone, not the cheaper one in the zone that is full",
			steps:       oneScheduledPodSteps(withPodLimitPerZone(podLimitTestBasicGroup("g")), podLimitTestAssignedPod("mid-b", "node-b", 50)),
			wantNodes:   map[string]string{"g1": "node-a", "g2": "node-b"},
			wantRemoved: []string{"mid-b"},
			wantKept:    []string{"low-a"},
		},
		{
			name:        "without a limit the cheaper pod is evicted, in the zone of the first pod",
			steps:       oneScheduledPodSteps(podLimitTestBasicGroup("g"), podLimitTestAssignedPod("mid-b", "node-b", 50)),
			wantNodes:   map[string]string{"g1": "node-a", "g2": "node-a"},
			wantRemoved: []string{"low-a"},
			wantKept:    []string{"mid-b"},
		},
		{
			name:         "gate disabled: the limit is dropped and the cheaper pod is evicted, in the zone of the first pod",
			gateDisabled: true,
			steps:        oneScheduledPodSteps(withPodLimitPerZone(podLimitTestBasicGroup("g")), podLimitTestAssignedPod("mid-b", "node-b", 50)),
			wantNodes:    map[string]string{"g1": "node-a", "g2": "node-a"},
			wantRemoved:  []string{"low-a"},
			wantKept:     []string{"mid-b"},
		},
		{
			name:        "the other zone has no lower priority pod: no pod is evicted",
			steps:       oneScheduledPodSteps(withPodLimitPerZone(podLimitTestBasicGroup("g")), podLimitTestAssignedPod("high-b", "node-b", podLimitTestPriority)),
			wantNodes:   map[string]string{"g1": "node-a"},
			wantPending: []string{"g2"},
			wantKept:    []string{"low-a", "high-b"},
		},
		{
			name:        "there is no other zone: no pod is evicted",
			steps:       oneScheduledPodSteps(withPodLimitPerZone(podLimitTestBasicGroup("g")), nil),
			wantNodes:   map[string]string{"g1": "node-a"},
			wantPending: []string{"g2"},
			wantKept:    []string{"low-a"},
		},
		{
			name: "gang: one pod is evicted per zone, although evicting two in one zone makes room for the gang",
			steps: []stepsframework.Step{
				{Name: "Create node-a in zone-a with 2 CPU and node-b in zone-b with 1 CPU", CreateNodes: []*v1.Node{
					podLimitTestNode("node-a", "zone-a", "2"), podLimitTestNode("node-b", "zone-b", "1"),
				}},
				{Name: "Fill both nodes", CreatePods: []*v1.Pod{
					podLimitTestAssignedPod("low-a1", "node-a", 10), podLimitTestAssignedPod("low-a2", "node-a", 10), podLimitTestAssignedPod("mid-b", "node-b", 50),
				}},
				{Name: "Create gang g of 2", CreatePodGroup: withPodLimitPerZone(podLimitTestGang("g", 2))},
				{Name: "Create g1 and g2", CreatePods: []*v1.Pod{podLimitTestGroupPod("g1", "g"), podLimitTestGroupPod("g2", "g")}},
				{Name: "Verify the gang is scheduled", WaitForPodsScheduled: []string{"g1", "g2"}},
				{Name: "Verify one pod of node-a is evicted", WaitForAnyPodsRemoved: &stepsframework.WaitForAnyPodsRemoved{Pods: []string{"low-a1", "low-a2"}, NumRemoved: 1}},
			},
			wantRemoved:    []string{"mid-b"},
			wantOnePerZone: []string{"g1", "g2"},
		},
		{
			name: "gang: no pod is evicted when the zones with lower priority pods are fewer than the pods of the gang",
			steps: []stepsframework.Step{
				{Name: "Create node-a1 and node-a2 in zone-a with 1 CPU each, and node-b in zone-b with 1 CPU", CreateNodes: []*v1.Node{
					podLimitTestNode("node-a1", "zone-a", "1"), podLimitTestNode("node-a2", "zone-a", "1"), podLimitTestNode("node-b", "zone-b", "1"),
				}},
				{Name: "Fill the nodes, node-b with a pod of the priority of the gang", CreatePods: []*v1.Pod{
					podLimitTestAssignedPod("low-a1", "node-a1", 10), podLimitTestAssignedPod("low-a2", "node-a2", 10), podLimitTestAssignedPod("high-b", "node-b", podLimitTestPriority),
				}},
				{Name: "Create gang g of 2", CreatePodGroup: withPodLimitPerZone(podLimitTestGang("g", 2))},
				{Name: "Create g1 and g2", CreatePods: []*v1.Pod{podLimitTestGroupPod("g1", "g"), podLimitTestGroupPod("g2", "g")}},
			},
			wantPending: []string{"g1", "g2"},
			wantKept:    []string{"low-a1", "low-a2", "high-b"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
				features.GenericWorkload:                 true,
				features.TopologyAwareWorkloadScheduling: true,
				features.CompositePodGroup:               true,
				features.PodGroupTopologySpread:          !tt.gateDisabled,
			})
			testCtx := schedulerutils.InitTestSchedulerWithNS(t, "pg-pod-limit-preemption",
				scheduler.WithPodMaxBackoffSeconds(0),
				scheduler.WithPodInitialBackoffSeconds(0),
			)
			cs, ns := testCtx.Client(), testCtx.Namespace()

			steps := tt.steps
			if len(tt.wantPending) > 0 {
				steps = append(steps, stepsframework.Step{Name: "Verify the pods are unschedulable", WaitForPodsUnschedulable: tt.wantPending})
			}
			var scheduled []string
			for pod := range tt.wantNodes {
				scheduled = append(scheduled, pod)
			}
			if len(scheduled) > 0 {
				steps = append(steps, stepsframework.Step{Name: "Verify the pods are scheduled", WaitForPodsScheduled: scheduled})
			}
			if len(tt.wantRemoved) > 0 {
				steps = append(steps, stepsframework.Step{Name: "Verify the pods are evicted", WaitForPodsRemoved: tt.wantRemoved})
			}
			if err := stepsframework.RunSteps(testCtx, t, ns, steps); err != nil {
				t.Fatal(err)
			}

			getPod := func(name string) *v1.Pod {
				pod, err := cs.CoreV1().Pods(ns).Get(testCtx, name, metav1.GetOptions{})
				if err != nil {
					t.Fatalf("getting pod %s: %v", name, err)
				}
				return pod
			}
			for name, node := range tt.wantNodes {
				if got := getPod(name).Spec.NodeName; got != node {
					t.Errorf("pod %s is on node %q, expected %q", name, got, node)
				}
			}
			zones := map[string]string{}
			for _, name := range tt.wantOnePerZone {
				node, err := cs.CoreV1().Nodes().Get(testCtx, getPod(name).Spec.NodeName, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				zone := node.Labels["zone"]
				if other, ok := zones[zone]; ok {
					t.Errorf("pods %s and %s are both in %s", other, name, zone)
				}
				zones[zone] = name
			}
			for _, name := range tt.wantPending {
				if pod := getPod(name); pod.Spec.NodeName != "" || pod.Status.NominatedNodeName != "" {
					t.Errorf("pod %s has node %q and nominated node %q, expected none", name, pod.Spec.NodeName, pod.Status.NominatedNodeName)
				}
			}

			// A pod that stays pending is retried. Watch for a while that no attempt evicts a pod.
			// In the other cases the pods are scheduled and nothing preempts anymore.
			var watch time.Duration
			if len(tt.wantPending) > 0 {
				watch = 2 * time.Second
			}
			evicted := func(ctx context.Context) (bool, error) {
				for _, name := range tt.wantKept {
					pod, err := cs.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
					if apierrors.IsNotFound(err) {
						t.Errorf("pod %s was evicted", name)
						return true, nil
					}
					if err != nil {
						return false, err
					}
					if pod.DeletionTimestamp != nil {
						t.Errorf("pod %s is being deleted", name)
						return true, nil
					}
					for _, cond := range pod.Status.Conditions {
						if cond.Type == v1.DisruptionTarget {
							t.Errorf("pod %s is a preemption victim: %s", name, cond.Message)
							return true, nil
						}
					}
				}
				return false, nil
			}
			if err := wait.PollUntilContextTimeout(testCtx, 100*time.Millisecond, watch, true, evicted); err != nil && !wait.Interrupted(err) {
				t.Fatal(err)
			}
		})
	}
}
