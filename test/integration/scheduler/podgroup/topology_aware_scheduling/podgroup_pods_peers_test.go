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
	"fmt"
	"slices"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/wait"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/component-base/metrics/testutil"
	"k8s.io/klog/v2"
	kubeschedulerconfigv1 "k8s.io/kube-scheduler/config/v1"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/scheduler"
	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	kubeschedulerscheme "k8s.io/kubernetes/pkg/scheduler/apis/config/scheme"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/names"
	schedmetrics "k8s.io/kubernetes/pkg/scheduler/metrics"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
	schedulerutils "k8s.io/kubernetes/test/integration/scheduler"
	stepsframework "k8s.io/kubernetes/test/integration/scheduler/podgroup/stepsframework"
	"k8s.io/utils/ptr"
)

func withTopology(pg *schedulingv1beta1.PodGroup, key string) *schedulingv1beta1.PodGroup {
	if pg.Spec.SchedulingConstraints == nil {
		pg.Spec.SchedulingConstraints = &schedulingv1beta1.PodGroupSchedulingConstraints{}
	}
	pg.Spec.SchedulingConstraints.Topology = append(pg.Spec.SchedulingConstraints.Topology, schedulingv1beta1.TopologyConstraint{Key: key})
	return pg
}

func withDistribution(pg *schedulingv1beta1.PodGroup, constraints ...schedulingv1beta1.TopologyDistributionConstraint) *schedulingv1beta1.PodGroup {
	if pg.Spec.SchedulingConstraints == nil {
		pg.Spec.SchedulingConstraints = &schedulingv1beta1.PodGroupSchedulingConstraints{}
	}
	pg.Spec.SchedulingConstraints.Distribution = append(pg.Spec.SchedulingConstraints.Distribution, constraints...)
	return pg
}

func withCompositeDistribution(cpg *schedulingv1beta1.CompositePodGroup, constraints ...schedulingv1beta1.TopologyDistributionConstraint) *schedulingv1beta1.CompositePodGroup {
	if cpg.Spec.SchedulingConstraints == nil {
		cpg.Spec.SchedulingConstraints = &schedulingv1beta1.CompositePodGroupSchedulingConstraints{}
	}
	cpg.Spec.SchedulingConstraints.Distribution = append(cpg.Spec.SchedulingConstraints.Distribution, constraints...)
	return cpg
}

func podLimit(key string, maxPodsPerDomain int32) schedulingv1beta1.TopologyDistributionConstraint {
	return schedulingv1beta1.TopologyDistributionConstraint{Type: schedulingv1beta1.TopologyDistributionPods, Key: key, MaxPodsPerDomain: ptr.To(maxPodsPerDomain)}
}

func peerLimit(key string, maxGroupsPerDomain int32, app string) schedulingv1beta1.TopologyDistributionConstraint {
	return schedulingv1beta1.TopologyDistributionConstraint{
		Type:               schedulingv1beta1.TopologyDistributionPeerGroups,
		Key:                key,
		MaxGroupsPerDomain: ptr.To(maxGroupsPerDomain),
		GroupSelector:      &metav1.LabelSelector{MatchLabels: map[string]string{"app": app}},
	}
}

// rootGang returns a gang PodGroup without a parent. app is its "app" label, empty for none.
func rootGang(name, app string, minCount int32) *schedulingv1beta1.PodGroup {
	w := st.MakePodGroup().Name(name).WorkloadRef("workload", "pg").MinCount(minCount).Priority(100)
	if app != "" {
		w = w.Label("app", app)
	}
	return w.Obj()
}

func rootBasic(name, app string) *schedulingv1beta1.PodGroup {
	w := st.MakePodGroup().Name(name).WorkloadRef("workload", "pg").BasicPolicy().Priority(100)
	if app != "" {
		w = w.Label("app", app)
	}
	return w.Obj()
}

type maxPerDomain struct {
	pods []string
	key  string
	max  int
}

func TestPodGroupPodsAndPeersPlacement(t *testing.T) {
	tests := []struct {
		scenario
		gateEnabled bool
		// distinctDomains lists pod sets that must each sit in a different rack.
		distinctDomains [][]string
		// maxPerDomain limits how many of the listed pods may share a domain.
		maxPerDomain *maxPerDomain
	}{
		{
			gateEnabled: true,
			scenario: scenario{
				name: "pod limit, gang: waits until there is a rack for every pod",
				steps: []stepsframework.Step{
					{
						Name: "Create 2 racks with 4 CPU each, enough capacity for 3 pods if they could share",
						CreateNodes: []*v1.Node{
							makeNodeWithCPU("node-r1", "rack-1", "zone-1", "4"),
							makeNodeWithCPU("node-r2", "rack-2", "zone-1", "4"),
						},
					},
					{Name: "Create a gang PodGroup of 3 with one pod per rack", CreatePodGroup: withDistribution(rootGang("pg", "", 3), podLimit("rack", 1))},
					{Name: "Create 3 pods", CreatePods: []*v1.Pod{makePod("p1", "pg"), makePod("p2", "pg"), makePod("p3", "pg")}},
					{Name: "Verify no pod is scheduled: 3 pods need 3 racks", WaitForPodsUnschedulable: []string{"p1", "p2", "p3"}},
					{Name: "Add a third rack", CreateNodes: []*v1.Node{makeNodeWithCPU("node-r3", "rack-3", "zone-1", "4")}},
					{Name: "Verify all pods are scheduled", WaitForPodsScheduled: []string{"p1", "p2", "p3"}},
				},
			},
			distinctDomains: [][]string{{"p1"}, {"p2"}, {"p3"}},
		},
		{
			gateEnabled: true,
			scenario: scenario{
				name: "pod limit, maxPodsPerDomain 2: a pod waits for a place and gets it when a pod of its group is deleted",
				steps: []stepsframework.Step{
					{
						Name: "Create rack-1 with 8 CPU and rack-2 with 4 CPU",
						CreateNodes: []*v1.Node{
							makeNodeWithCPU("node-r1", "rack-1", "zone-1", "8"),
							makeNodeWithCPU("node-r2", "rack-2", "zone-1", "4"),
						},
					},
					{Name: "Create a basic PodGroup with at most 2 pods per rack", CreatePodGroup: withDistribution(rootBasic("pg", ""), podLimit("rack", 2))},
					{Name: "Create 4 pods", CreatePods: []*v1.Pod{makePod("p1", "pg"), makePod("p2", "pg"), makePod("p3", "pg"), makePod("p4", "pg")}},
					{Name: "Verify 4 pods are scheduled", WaitForPodsScheduled: []string{"p1", "p2", "p3", "p4"}},
					{Name: "Create a fifth pod", CreatePods: []*v1.Pod{makePod("p5", "pg")}},
					{Name: "Verify it is not scheduled although rack-1 has free CPU", WaitForPodsUnschedulable: []string{"p5"}},
					{Name: "Delete a pod of the group", DeletePods: []string{"p1"}},
					{Name: "Verify the fifth pod is scheduled", WaitForPodsScheduled: []string{"p5"}},
				},
			},
			maxPerDomain: &maxPerDomain{pods: []string{"p2", "p3", "p4", "p5"}, key: "rack", max: 2},
		},
		{
			gateEnabled: true,
			scenario: scenario{
				name: "pod limit with a topology constraint on a coarser key: all pods in one zone, each in a rack of its own",
				steps: []stepsframework.Step{
					{
						Name: "Create zone-1 with 2 racks and zone-2 with 3 racks",
						CreateNodes: []*v1.Node{
							makeNodeWithCPU("node-r1", "rack-1", "zone-1", "4"),
							makeNodeWithCPU("node-r2", "rack-2", "zone-1", "4"),
							makeNodeWithCPU("node-r3", "rack-3", "zone-2", "4"),
							makeNodeWithCPU("node-r4", "rack-4", "zone-2", "4"),
							makeNodeWithCPU("node-r5", "rack-5", "zone-2", "4"),
						},
					},
					{
						Name:           "Create a gang PodGroup of 3 in one zone with one pod per rack",
						CreatePodGroup: withDistribution(withTopology(rootGang("pg", "", 3), "zone"), podLimit("rack", 1)),
					},
					{Name: "Create 3 pods", CreatePods: []*v1.Pod{makePod("p1", "pg"), makePod("p2", "pg"), makePod("p3", "pg")}},
					{Name: "Verify all pods are scheduled", WaitForPodsScheduled: []string{"p1", "p2", "p3"}},
					{
						Name:              "Verify the pods are in zone-2, the only zone with 3 racks",
						VerifyAssignments: &stepsframework.VerifyAssignments{Pods: []string{"p1", "p2", "p3"}, Nodes: sets.New("node-r3", "node-r4", "node-r5")},
					},
				},
			},
			distinctDomains: [][]string{{"p1"}, {"p2"}, {"p3"}},
		},
		{
			gateEnabled: false,
			scenario: scenario{
				name: "gate disabled: the pod limit is dropped on create and pods share a rack",
				steps: []stepsframework.Step{
					{Name: "Create 1 rack with 4 CPU", CreateNodes: []*v1.Node{makeNodeWithCPU("node-r1", "rack-1", "zone-1", "4")}},
					{Name: "Create a gang PodGroup of 3 with one pod per rack", CreatePodGroup: withDistribution(rootGang("pg", "", 3), podLimit("rack", 1))},
					{Name: "Create 3 pods", CreatePods: []*v1.Pod{makePod("p1", "pg"), makePod("p2", "pg"), makePod("p3", "pg")}},
					{Name: "Verify all pods are scheduled in the one rack", WaitForPodsScheduled: []string{"p1", "p2", "p3"}},
				},
			},
		},
		{
			gateEnabled: true,
			scenario: scenario{
				name: "peer limit: groups without a common parent take a rack each, and a third waits for one",
				steps: []stepsframework.Step{
					{
						Name: "Create 2 racks with 8 CPU each, enough capacity for 3 groups of 2 CPU if they could share",
						CreateNodes: []*v1.Node{
							makeNodeWithCPU("node-r1", "rack-1", "zone-1", "8"),
							makeNodeWithCPU("node-r2", "rack-2", "zone-1", "8"),
						},
					},
					{Name: "Create group a", CreatePodGroup: withDistribution(rootGang("a", "x", 2), peerLimit("rack", 1, "x"))},
					{Name: "Create group b", CreatePodGroup: withDistribution(rootGang("b", "x", 2), peerLimit("rack", 1, "x"))},
					{Name: "Create group c", CreatePodGroup: withDistribution(rootGang("c", "x", 2), peerLimit("rack", 1, "x"))},
					{Name: "Create the pods of a and b", CreatePods: []*v1.Pod{makePod("a1", "a"), makePod("a2", "a"), makePod("b1", "b"), makePod("b2", "b")}},
					{Name: "Verify a and b are scheduled", WaitForPodsScheduled: []string{"a1", "a2", "b1", "b2"}},
					{Name: "Verify a is in one rack", VerifyAssignedInOneDomain: &stepsframework.VerifyAssignedInOneDomain{Pods: []string{"a1", "a2"}, TopologyKey: "rack"}},
					{Name: "Verify b is in one rack", VerifyAssignedInOneDomain: &stepsframework.VerifyAssignedInOneDomain{Pods: []string{"b1", "b2"}, TopologyKey: "rack"}},
					{Name: "Create the pods of c", CreatePods: []*v1.Pod{makePod("c1", "c"), makePod("c2", "c")}},
					{Name: "Verify c is not scheduled although both racks have free CPU", WaitForPodsUnschedulable: []string{"c1", "c2"}},
					{Name: "Delete the pods of a", DeletePods: []string{"a1", "a2"}},
					{Name: "Verify c is scheduled", WaitForPodsScheduled: []string{"c1", "c2"}},
				},
			},
			distinctDomains: [][]string{{"b1", "b2"}, {"c1", "c2"}},
		},
		{
			gateEnabled: true,
			scenario: scenario{
				name: "peer limit: a selected group without a constraint of its own stays out of the rack",
				steps: []stepsframework.Step{
					{
						Name: "Create rack-1 with 8 CPU and rack-2 with 2 CPU",
						CreateNodes: []*v1.Node{
							makeNodeWithCPU("node-r1", "rack-1", "zone-1", "8"),
							makeNodeWithCPU("node-r2", "rack-2", "zone-1", "2"),
						},
					},
					{Name: "Group a already runs one pod on rack-1", CreatePods: []*v1.Pod{makeAssignedGroupPod("a1", "a", "node-r1", "1")}},
					{Name: "Create group a, exclusive against groups labeled x", CreatePodGroup: withDistribution(rootGang("a", "", 1), peerLimit("rack", 1, "x"))},
					{Name: "Create group b, labeled x, without constraints", CreatePodGroup: rootGang("b", "x", 2)},
					{Name: "Create group c, not labeled, without constraints", CreatePodGroup: rootGang("c", "", 2)},
					{Name: "Create the pods of b, which fit rack-2 exactly", CreatePods: []*v1.Pod{makePod("b1", "b"), makePod("b2", "b")}},
					{Name: "Verify b is scheduled", WaitForPodsScheduled: []string{"b1", "b2"}},
					{
						Name:              "Verify b is on rack-2 although rack-1 has more free CPU",
						VerifyAssignments: &stepsframework.VerifyAssignments{Pods: []string{"b1", "b2"}, Nodes: sets.New("node-r2")},
					},
					{Name: "Create the pods of c", CreatePods: []*v1.Pod{makePod("c1", "c"), makePod("c2", "c")}},
					{Name: "Verify c, which a does not select, is scheduled on rack-1", WaitForPodsScheduled: []string{"c1", "c2"}},
					{
						Name:              "Verify c shares rack-1 with a",
						VerifyAssignments: &stepsframework.VerifyAssignments{Pods: []string{"c1", "c2"}, Nodes: sets.New("node-r1")},
					},
				},
			},
		},
		{
			gateEnabled: true,
			scenario: scenario{
				name: "peer limit, maxGroupsPerDomain 2: two selected groups share a rack and a third waits for another",
				steps: []stepsframework.Step{
					{Name: "Create 1 rack with 8 CPU, enough capacity for 3 groups", CreateNodes: []*v1.Node{makeNodeWithCPU("node-r1", "rack-1", "zone-1", "8")}},
					{Name: "Create group a", CreatePodGroup: withDistribution(rootGang("a", "x", 1), peerLimit("rack", 2, "x"))},
					{Name: "Create group b", CreatePodGroup: withDistribution(rootGang("b", "x", 1), peerLimit("rack", 2, "x"))},
					{Name: "Create group c", CreatePodGroup: withDistribution(rootGang("c", "x", 1), peerLimit("rack", 2, "x"))},
					{Name: "Create the pods of a and b", CreatePods: []*v1.Pod{makePod("a1", "a"), makePod("b1", "b")}},
					{Name: "Verify a and b are scheduled in the one rack", WaitForPodsScheduled: []string{"a1", "b1"}},
					{Name: "Create the pod of c", CreatePods: []*v1.Pod{makePod("c1", "c")}},
					{Name: "Verify c is not scheduled although rack-1 has free CPU", WaitForPodsUnschedulable: []string{"c1"}},
					{Name: "Add a second rack", CreateNodes: []*v1.Node{makeNodeWithCPU("node-r2", "rack-2", "zone-1", "8")}},
					{Name: "Verify c is scheduled", WaitForPodsScheduled: []string{"c1"}},
					{
						Name:              "Verify c is on rack-2",
						VerifyAssignments: &stepsframework.VerifyAssignments{Pods: []string{"c1"}, Nodes: sets.New("node-r2")},
					},
				},
			},
		},
		{
			gateEnabled: true,
			scenario: scenario{
				name: "peer limit on a CompositePodGroup: the tree stays out of the rack of a selected group and keeps others out of its own",
				steps: []stepsframework.Step{
					{
						Name: "Create rack-1 with 8 CPU and rack-2 with 4 CPU",
						CreateNodes: []*v1.Node{
							makeNodeWithCPU("node-r1", "rack-1", "zone-1", "8"),
							makeNodeWithCPU("node-r2", "rack-2", "zone-1", "4"),
						},
					},
					{Name: "Group b already runs one pod on rack-1", CreatePods: []*v1.Pod{makeAssignedGroupPod("b1", "b", "node-r1", "1")}},
					{Name: "Create group b, labeled x, without constraints", CreatePodGroup: rootGang("b", "x", 1)},
					{
						Name:                    "Create CompositePodGroup tree, exclusive against groups labeled x",
						CreateCompositePodGroup: withCompositeDistribution(makeBasicCompositePodGroup("tree", "", ""), peerLimit("rack", 1, "x")),
					},
					{Name: "Create its child PodGroup leaf", CreatePodGroup: makeGangPodGroupWithParent("leaf", "tree", "", 2)},
					{Name: "Create the pods of leaf", CreatePods: []*v1.Pod{makePod("l1", "leaf"), makePod("l2", "leaf")}},
					{Name: "Verify leaf is scheduled", WaitForPodsScheduled: []string{"l1", "l2"}},
					{
						Name:              "Verify leaf is on rack-2 although rack-1 has more free CPU",
						VerifyAssignments: &stepsframework.VerifyAssignments{Pods: []string{"l1", "l2"}, Nodes: sets.New("node-r2")},
					},
					{Name: "Create group c, labeled x, without constraints", CreatePodGroup: rootGang("c", "x", 2)},
					{Name: "Create the pods of c, which fit on either rack", CreatePods: []*v1.Pod{makePod("c1", "c"), makePod("c2", "c")}},
					{Name: "Verify c is scheduled", WaitForPodsScheduled: []string{"c1", "c2"}},
					{
						Name:              "Verify c is on rack-1, out of the rack of the tree",
						VerifyAssignments: &stepsframework.VerifyAssignments{Pods: []string{"c1", "c2"}, Nodes: sets.New("node-r1")},
					},
				},
			},
		},
		{
			gateEnabled: true,
			scenario: scenario{
				name:         "CompositePodGroup disabled: pod and peer limits on PodGroups are enforced",
				featureGates: featuregatetesting.FeatureOverrides{features.CompositePodGroup: false},
				steps: []stepsframework.Step{
					{
						Name: "Create 3 racks with 8 CPU each",
						CreateNodes: []*v1.Node{
							makeNodeWithCPU("node-r1", "rack-1", "zone-1", "8"),
							makeNodeWithCPU("node-r2", "rack-2", "zone-1", "8"),
							makeNodeWithCPU("node-r3", "rack-3", "zone-1", "8"),
						},
					},
					{Name: "Create group a, exclusive against groups labeled x", CreatePodGroup: withDistribution(rootGang("a", "x", 2), peerLimit("rack", 1, "x"))},
					{Name: "Create group b, exclusive against groups labeled x", CreatePodGroup: withDistribution(rootGang("b", "x", 2), peerLimit("rack", 1, "x"))},
					{Name: "Create group s with one pod per rack", CreatePodGroup: withDistribution(rootGang("s", "", 3), podLimit("rack", 1))},
					{
						Name: "Create the pods",
						CreatePods: []*v1.Pod{
							makePod("a1", "a"), makePod("a2", "a"), makePod("b1", "b"), makePod("b2", "b"),
							makePod("s1", "s"), makePod("s2", "s"), makePod("s3", "s"),
						},
					},
					{Name: "Verify all pods are scheduled", WaitForPodsScheduled: []string{"a1", "a2", "b1", "b2", "s1", "s2", "s3"}},
					{Name: "Verify a is in one rack", VerifyAssignedInOneDomain: &stepsframework.VerifyAssignedInOneDomain{Pods: []string{"a1", "a2"}, TopologyKey: "rack"}},
					{Name: "Verify b is in one rack", VerifyAssignedInOneDomain: &stepsframework.VerifyAssignedInOneDomain{Pods: []string{"b1", "b2"}, TopologyKey: "rack"}},
				},
			},
			distinctDomains: [][]string{{"a1", "a2"}, {"b1", "b2"}},
			maxPerDomain:    &maxPerDomain{pods: []string{"s1", "s2", "s3"}, key: "rack", max: 1},
		},
		{
			gateEnabled: false,
			scenario: scenario{
				name: "gate disabled: the peer limit is dropped on create and groups share a rack",
				steps: []stepsframework.Step{
					{Name: "Create 1 rack with 8 CPU", CreateNodes: []*v1.Node{makeNodeWithCPU("node-r1", "rack-1", "zone-1", "8")}},
					{Name: "Create group a", CreatePodGroup: withDistribution(rootGang("a", "x", 2), peerLimit("rack", 1, "x"))},
					{Name: "Create group b", CreatePodGroup: withDistribution(rootGang("b", "x", 2), peerLimit("rack", 1, "x"))},
					{Name: "Create the pods", CreatePods: []*v1.Pod{makePod("a1", "a"), makePod("a2", "a"), makePod("b1", "b"), makePod("b2", "b")}},
					{Name: "Verify all pods are scheduled in the one rack", WaitForPodsScheduled: []string{"a1", "a2", "b1", "b2"}},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gates := featuregatetesting.FeatureOverrides{
				features.CompositePodGroup:               true,
				features.GenericWorkload:                 true,
				features.TopologyAwareWorkloadScheduling: true,
				features.PodGroupTopologyDistribution:    tt.gateEnabled,
			}
			for gate, enabled := range tt.featureGates {
				gates[gate] = enabled
			}
			featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, gates)
			testCtx := schedulerutils.InitTestSchedulerWithNS(t, "pg-pods-peers",
				scheduler.WithPodMaxBackoffSeconds(0),
				scheduler.WithPodInitialBackoffSeconds(0),
			)
			if err := stepsframework.RunSteps(testCtx, t, testCtx.Namespace(), tt.steps); err != nil {
				t.Fatal(err)
			}
			domainOf := func(podName, key string) string {
				pod, err := testCtx.Client().CoreV1().Pods(testCtx.Namespace()).Get(testCtx, podName, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				node, err := testCtx.Client().CoreV1().Nodes().Get(testCtx, pod.Spec.NodeName, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				return node.Labels[key]
			}
			seen := map[string]string{}
			for _, group := range tt.distinctDomains {
				domain := domainOf(group[0], "rack")
				if other, ok := seen[domain]; ok {
					t.Errorf("pods %v and %v share %s", group, other, domain)
				}
				seen[domain] = fmt.Sprint(group)
			}
			if tt.maxPerDomain != nil {
				count := map[string]int{}
				for _, pod := range tt.maxPerDomain.pods {
					count[domainOf(pod, tt.maxPerDomain.key)]++
				}
				for domain, n := range count {
					if n > tt.maxPerDomain.max {
						t.Errorf("%d pods in %s, the limit is %d", n, domain, tt.maxPerDomain.max)
					}
				}
			}
		})
	}
}

// TestPeerLimitCountsDeletedPodGroup deletes a PodGroup, without its protection finalizer, while
// its pod stays on rack-1. The labels are gone with the object, and the pod still has to keep a
// group with a peer limit out of rack-1 until it is deleted.
func TestPeerLimitCountsDeletedPodGroup(t *testing.T) {
	featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
		features.CompositePodGroup:               true,
		features.GenericWorkload:                 true,
		features.TopologyAwareWorkloadScheduling: true,
		features.PodGroupTopologyDistribution:    true,
	})
	testCtx := schedulerutils.InitTestSchedulerWithNS(t, "pg-peers-deleted",
		scheduler.WithPodMaxBackoffSeconds(0),
		scheduler.WithPodInitialBackoffSeconds(0),
	)
	ns := testCtx.Namespace()

	if err := stepsframework.RunSteps(testCtx, t, ns, []stepsframework.Step{
		{Name: "Create rack-1, the only rack, with 4 CPU", CreateNodes: []*v1.Node{makeNodeWithCPU("node-r1", "rack-1", "zone-1", "4")}},
		{Name: "Create group old, labeled x, without constraints", CreatePodGroup: rootGang("old", "x", 1)},
		{Name: "Create the pod of old", CreatePods: []*v1.Pod{makePod("p-old", "old")}},
		{Name: "Verify old is scheduled on rack-1", WaitForPodsScheduled: []string{"p-old"}},
	}); err != nil {
		t.Fatal(err)
	}

	podGroups := testCtx.Client().SchedulingV1beta1().PodGroups(ns)
	if _, err := podGroups.Patch(testCtx, "old", types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{}); err != nil {
		t.Fatalf("clearing finalizers of old: %v", err)
	}
	if err := podGroups.Delete(testCtx, "old", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("deleting old: %v", err)
	}
	// With the object still in the scheduler cache the group would be selected by its label,
	// which is not what this test is about.
	oldKey := fwk.PodGroupKey(ns, "old")
	if err := wait.PollUntilContextTimeout(testCtx, 10*time.Millisecond, wait.ForeverTestTimeout, true, func(context.Context) (bool, error) {
		return slices.Contains(testCtx.Scheduler.Cache.PodGroupStates().ListWithoutObject(ns), oldKey), nil
	}); err != nil {
		t.Fatalf("waiting for the scheduler to see old deleted while its pod runs: %v", err)
	}

	if err := stepsframework.RunSteps(testCtx, t, ns, []stepsframework.Step{
		{Name: "Create group new, exclusive against groups labeled x", CreatePodGroup: withDistribution(rootGang("new", "", 1), peerLimit("rack", 1, "x"))},
		{Name: "Create the pod of new, which fits on rack-1", CreatePods: []*v1.Pod{makePod("p-new", "new")}},
		{Name: "Verify new is not scheduled: the pod of the deleted group holds rack-1", WaitForPodsUnschedulable: []string{"p-new"}},
		{Name: "Delete the pod of the deleted group", DeletePods: []string{"p-old"}},
		{Name: "Verify new is scheduled", WaitForPodsScheduled: []string{"p-new"}},
	}); err != nil {
		t.Fatal(err)
	}
}

// TestPeerLimitAfterPodGroupRecreated checks that a group whose object comes back while its
// pod runs is counted by its labels again, and that a group waiting for the domain is
// scheduled without any other change to the cluster. A rejected pod group is retried after
// its backoff, so the test keeps a backoff instead of retrying in a loop.
func TestPeerLimitAfterPodGroupRecreated(t *testing.T) {
	tests := []struct {
		name string
		// app is the label of the recreated group. The waiting group selects x.
		app           string
		wantScheduled bool
	}{
		{name: "recreated with a label the selector does not match", app: "y", wantScheduled: true},
		{name: "recreated with the selected label", app: "x", wantScheduled: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
				features.CompositePodGroup:               true,
				features.GenericWorkload:                 true,
				features.TopologyAwareWorkloadScheduling: true,
				features.PodGroupTopologyDistribution:    true,
			})
			testCtx := schedulerutils.InitTestSchedulerWithNS(t, "pg-peers-recreated",
				scheduler.WithPodInitialBackoffSeconds(1),
				scheduler.WithPodMaxBackoffSeconds(2),
			)
			ns := testCtx.Namespace()

			if err := stepsframework.RunSteps(testCtx, t, ns, []stepsframework.Step{
				{Name: "Create rack-1, the only rack, with 4 CPU", CreateNodes: []*v1.Node{makeNodeWithCPU("node-r1", "rack-1", "zone-1", "4")}},
				{Name: "Create group old, labeled x, without constraints", CreatePodGroup: rootGang("old", "x", 1)},
				{Name: "Create the pod of old", CreatePods: []*v1.Pod{makePod("p-old", "old")}},
				{Name: "Verify old is scheduled on rack-1", WaitForPodsScheduled: []string{"p-old"}},
			}); err != nil {
				t.Fatal(err)
			}

			podGroups := testCtx.Client().SchedulingV1beta1().PodGroups(ns)
			if _, err := podGroups.Patch(testCtx, "old", types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{}); err != nil {
				t.Fatalf("clearing finalizers of old: %v", err)
			}
			if err := podGroups.Delete(testCtx, "old", metav1.DeleteOptions{}); err != nil {
				t.Fatalf("deleting old: %v", err)
			}
			oldKey := fwk.PodGroupKey(ns, "old")
			withoutObject := func() bool {
				return slices.Contains(testCtx.Scheduler.Cache.PodGroupStates().ListWithoutObject(ns), oldKey)
			}
			if err := wait.PollUntilContextTimeout(testCtx, 10*time.Millisecond, wait.ForeverTestTimeout, true, func(context.Context) (bool, error) {
				return withoutObject(), nil
			}); err != nil {
				t.Fatalf("waiting for the scheduler to see old deleted while its pod runs: %v", err)
			}

			// Nothing but the PodGroup is created from here on: no node, pod or label changes.
			steps := []stepsframework.Step{
				{Name: "Create group new, exclusive against groups labeled x", CreatePodGroup: withDistribution(rootGang("new", "", 1), peerLimit("rack", 1, "x"))},
				{Name: "Create the pod of new, which fits on rack-1", CreatePods: []*v1.Pod{makePod("p-new", "new")}},
				{Name: "Verify new is not scheduled: the group without an object holds rack-1", WaitForPodsUnschedulable: []string{"p-new"}},
				{Name: "Create group old again", CreatePodGroup: rootGang("old", tt.app, 1)},
			}
			if tt.wantScheduled {
				steps = append(steps, stepsframework.Step{Name: "Verify new is scheduled: old is not selected", WaitForPodsScheduled: []string{"p-new"}})
			}
			if err := stepsframework.RunSteps(testCtx, t, ns, steps); err != nil {
				t.Fatal(err)
			}
			if tt.wantScheduled {
				return
			}

			if err := wait.PollUntilContextTimeout(testCtx, 10*time.Millisecond, wait.ForeverTestTimeout, true, func(context.Context) (bool, error) {
				return !withoutObject(), nil
			}); err != nil {
				t.Fatalf("waiting for the scheduler to see old again: %v", err)
			}
			// A scheduling attempt after the object is back must still reject the pod.
			testCtx.Scheduler.SchedulingQueue.MoveAllToActiveOrBackoffQueue(klog.FromContext(testCtx), framework.EventUnschedulableTimeout, nil, nil, nil)
			if err := stepsframework.RunSteps(testCtx, t, ns, []stepsframework.Step{
				{Name: "Verify new is still not scheduled: old is selected by its label", WaitForPodsUnschedulable: []string{"p-new"}},
				{Name: "Delete the pod of old", DeletePods: []string{"p-old"}},
				{Name: "Verify new is scheduled", WaitForPodsScheduled: []string{"p-new"}},
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestPodLimitWithOpportunisticBatching checks that a pod limit holds with and without
// opportunistic batching, and that with it pods of the group are placed on hinted nodes.
func TestPodLimitWithOpportunisticBatching(t *testing.T) {
	for _, batching := range []bool{true, false} {
		t.Run(fmt.Sprintf("OpportunisticBatching=%v", batching), func(t *testing.T) {
			testPodLimitWithOpportunisticBatching(t, batching)
		})
	}
}

func testPodLimitWithOpportunisticBatching(t *testing.T, batching bool) {
	featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
		features.CompositePodGroup:               true,
		features.GenericWorkload:                 true,
		features.TopologyAwareWorkloadScheduling: true,
		features.PodGroupTopologyDistribution:    true,
		features.OpportunisticBatching:           batching,
	})
	// PodTopologySpread does not sign pods while it has default constraints.
	gvk := kubeschedulerconfigv1.SchemeGroupVersion.WithKind("KubeSchedulerConfiguration")
	cfg := config.KubeSchedulerConfiguration{}
	if _, _, err := kubeschedulerscheme.Codecs.UniversalDecoder().Decode(nil, &gvk, &cfg); err != nil {
		t.Fatal(err)
	}
	for _, pluginConfig := range cfg.Profiles[0].PluginConfig {
		if pluginConfig.Name == names.PodTopologySpread {
			args := pluginConfig.Args.(*config.PodTopologySpreadArgs)
			args.DefaultConstraints = []v1.TopologySpreadConstraint{}
			args.DefaultingType = config.ListDefaulting
		}
	}
	testCtx := schedulerutils.InitTestSchedulerWithNS(t, "pg-pods-batching",
		scheduler.WithProfiles(cfg.Profiles...),
		scheduler.WithPodMaxBackoffSeconds(0),
		scheduler.WithPodInitialBackoffSeconds(0),
	)
	hintUsed := func() float64 {
		v, err := testutil.GetCounterMetricValue(schedmetrics.BatchAttemptStats.WithLabelValues(v1.DefaultSchedulerName, schedmetrics.BatchAttemptHintUsed))
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	before := hintUsed()

	const racks, nodesPerRack, maxPerRack = 4, 3, 2
	var nodes []*v1.Node
	for r := 1; r <= racks; r++ {
		for n := 1; n <= nodesPerRack; n++ {
			nodes = append(nodes, makeNodeWithCPU(fmt.Sprintf("node-r%d-%d", r, n), fmt.Sprintf("rack-%d", r), "zone-1", "4"))
		}
	}
	var pods []*v1.Pod
	var podNames []string
	for i := 1; i <= racks*maxPerRack; i++ {
		podNames = append(podNames, fmt.Sprintf("p%d", i))
		pods = append(pods, makePod(podNames[i-1], "pg"))
	}
	steps := []stepsframework.Step{
		{Name: "Create 4 racks of 3 nodes", CreateNodes: nodes},
		{Name: "Create a basic PodGroup with at most 2 pods per rack", CreatePodGroup: withDistribution(rootBasic("pg", ""), podLimit("rack", maxPerRack))},
		{Name: "Create 8 pods", CreatePods: pods},
		{Name: "Verify all pods are scheduled", WaitForPodsScheduled: podNames},
		{Name: "Create a ninth pod", CreatePods: []*v1.Pod{makePod("p9", "pg")}},
		{Name: "Verify it is not scheduled: every rack has 2 pods of the group", WaitForPodsUnschedulable: []string{"p9"}},
	}
	if err := stepsframework.RunSteps(testCtx, t, testCtx.Namespace(), steps); err != nil {
		t.Fatal(err)
	}

	perRack := map[string]int{}
	for _, name := range podNames {
		pod, err := testCtx.Client().CoreV1().Pods(testCtx.Namespace()).Get(testCtx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		node, err := testCtx.Client().CoreV1().Nodes().Get(testCtx, pod.Spec.NodeName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		perRack[node.Labels["rack"]]++
	}
	for rack, n := range perRack {
		if n > maxPerRack {
			t.Errorf("%d pods in %s, the limit is %d", n, rack, maxPerRack)
		}
	}
	used := hintUsed() - before
	t.Logf("%v of %d pods were placed on a hinted node", used, len(pods))
	if batching && used == 0 {
		t.Errorf("no pod was placed on a hinted node")
	}
	if !batching && used != 0 {
		t.Errorf("%v pods were placed on a hinted node with batching disabled", used)
	}
}
