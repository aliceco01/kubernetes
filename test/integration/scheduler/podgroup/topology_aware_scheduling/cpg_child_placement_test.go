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
	"fmt"
	"testing"

	v1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/scheduler"
	schedulerutils "k8s.io/kubernetes/test/integration/scheduler"
	stepsframework "k8s.io/kubernetes/test/integration/scheduler/podgroup/stepsframework"
	"k8s.io/utils/ptr"
)

func withChildrenConstraint(cpg *schedulingv1beta1.CompositePodGroup, key string, maxGroupsPerDomain int32) *schedulingv1beta1.CompositePodGroup {
	if cpg.Spec.SchedulingConstraints == nil {
		cpg.Spec.SchedulingConstraints = &schedulingv1beta1.CompositePodGroupSchedulingConstraints{}
	}
	cpg.Spec.SchedulingConstraints.TopologySpread = append(cpg.Spec.SchedulingConstraints.TopologySpread, schedulingv1beta1.PodGroupTopologySpreadConstraint{
		Type:               schedulingv1beta1.PodGroupTopologySpreadChildGroups,
		Key:                key,
		MaxGroupsPerDomain: ptr.To(maxGroupsPerDomain),
	})
	return cpg
}

func TestCPGPodGroupTopologySpread(t *testing.T) {
	tests := []struct {
		scenario
		gateEnabled bool
		// distinctDomains lists pod sets that must each sit in a different domain of distinctKey.
		distinctDomains [][]string
		// distinctKey defaults to "rack".
		distinctKey string
	}{
		{
			gateEnabled: true,
			scenario: scenario{
				name: "gang parent, exclusive racks: waits until there is a free rack per child",
				steps: []stepsframework.Step{
					{
						Name: "Create 2 racks with 4 CPU each, enough capacity for 3 children of 2 CPU if they could share",
						CreateNodes: []*v1.Node{
							makeNodeWithCPU("node-r1", "rack-1", "zone-1", "4"),
							makeNodeWithCPU("node-r2", "rack-2", "zone-1", "4"),
						},
					},
					{
						Name:                    "Create the root CompositePodGroup (Gang, minGroupCount=3, one child per rack)",
						CreateCompositePodGroup: withChildrenConstraint(makeGangCompositePodGroup("cpg-root", "", "", 3), "rack", 1),
					},
					{Name: "Create pg1", CreatePodGroup: makeGangPodGroupWithParent("pg1", "cpg-root", "", 2)},
					{Name: "Create pg2", CreatePodGroup: makeGangPodGroupWithParent("pg2", "cpg-root", "", 2)},
					{Name: "Create pg3", CreatePodGroup: makeGangPodGroupWithParent("pg3", "cpg-root", "", 2)},
					{
						Name: "Create 2 pods of 1 CPU for each child",
						CreatePods: []*v1.Pod{
							makePod("p1", "pg1"), makePod("p2", "pg1"),
							makePod("p3", "pg2"), makePod("p4", "pg2"),
							makePod("p5", "pg3"), makePod("p6", "pg3"),
						},
					},
					{
						Name:                     "Verify no pod is scheduled: 3 children need 3 racks",
						WaitForPodsUnschedulable: []string{"p1", "p2", "p3", "p4", "p5", "p6"},
					},
					{
						Name:        "Add a third rack",
						CreateNodes: []*v1.Node{makeNodeWithCPU("node-r3", "rack-3", "zone-1", "4")},
					},
					{
						Name:                 "Verify all pods are scheduled",
						WaitForPodsScheduled: []string{"p1", "p2", "p3", "p4", "p5", "p6"},
					},
					{
						Name:                      "Verify pg1 is in one rack",
						VerifyAssignedInOneDomain: &stepsframework.VerifyAssignedInOneDomain{Pods: []string{"p1", "p2"}, TopologyKey: "rack"},
					},
					{
						Name:                      "Verify pg2 is in one rack",
						VerifyAssignedInOneDomain: &stepsframework.VerifyAssignedInOneDomain{Pods: []string{"p3", "p4"}, TopologyKey: "rack"},
					},
					{
						Name:                      "Verify pg3 is in one rack",
						VerifyAssignedInOneDomain: &stepsframework.VerifyAssignedInOneDomain{Pods: []string{"p5", "p6"}, TopologyKey: "rack"},
					},
				},
			},
			distinctDomains: [][]string{{"p1", "p2"}, {"p3", "p4"}, {"p5", "p6"}},
		},
		{
			gateEnabled: false,
			scenario: scenario{
				name: "gate disabled: the child limit is dropped on create and children share racks",
				steps: []stepsframework.Step{
					{
						Name: "Create 2 racks with 4 CPU each",
						CreateNodes: []*v1.Node{
							makeNodeWithCPU("node-r1", "rack-1", "zone-1", "4"),
							makeNodeWithCPU("node-r2", "rack-2", "zone-1", "4"),
						},
					},
					{
						Name:                    "Create the root CompositePodGroup with a child limit",
						CreateCompositePodGroup: withChildrenConstraint(makeGangCompositePodGroup("cpg-root", "", "", 3), "rack", 1),
					},
					{Name: "Create pg1", CreatePodGroup: makeGangPodGroupWithParent("pg1", "cpg-root", "", 2)},
					{Name: "Create pg2", CreatePodGroup: makeGangPodGroupWithParent("pg2", "cpg-root", "", 2)},
					{Name: "Create pg3", CreatePodGroup: makeGangPodGroupWithParent("pg3", "cpg-root", "", 2)},
					{
						Name: "Create 2 pods of 1 CPU for each child",
						CreatePods: []*v1.Pod{
							makePod("p1", "pg1"), makePod("p2", "pg1"),
							makePod("p3", "pg2"), makePod("p4", "pg2"),
							makePod("p5", "pg3"), makePod("p6", "pg3"),
						},
					},
					{
						Name:                 "Verify all pods are scheduled on 2 racks",
						WaitForPodsScheduled: []string{"p1", "p2", "p3", "p4", "p5", "p6"},
					},
				},
			},
		},
		{
			gateEnabled: true,
			scenario: scenario{
				name: "basic parent: a child scheduled in a later cycle avoids the rack a running sibling holds",
				steps: []stepsframework.Step{
					{
						Name: "Create 2 racks with 4 CPU each",
						CreateNodes: []*v1.Node{
							makeNodeWithCPU("node-r1", "rack-1", "zone-1", "4"),
							makeNodeWithCPU("node-r2", "rack-2", "zone-1", "4"),
						},
					},
					{
						Name: "pg1 already runs one pod on rack-1, leaving 3 CPU free there",
						CreatePods: []*v1.Pod{
							makeAssignedGroupPod("existing", "pg1", "node-r1", "1"),
						},
					},
					{
						Name:                    "Create the root CompositePodGroup (Basic, one child per rack)",
						CreateCompositePodGroup: withChildrenConstraint(makeBasicCompositePodGroup("cpg-root", "", ""), "rack", 1),
					},
					{Name: "Create pg1", CreatePodGroup: makeGangPodGroupWithParent("pg1", "cpg-root", "", 1)},
					{Name: "Create pg2", CreatePodGroup: makeGangPodGroupWithParent("pg2", "cpg-root", "", 2)},
					{
						Name:       "Create pg2 pods, which would also fit on rack-1",
						CreatePods: []*v1.Pod{makePod("p1", "pg2"), makePod("p2", "pg2")},
					},
					{
						Name:                 "Verify pg2 is scheduled",
						WaitForPodsScheduled: []string{"p1", "p2"},
					},
					{
						Name:              "Verify pg2 is on rack-2",
						VerifyAssignments: &stepsframework.VerifyAssignments{Pods: []string{"p1", "p2"}, Nodes: sets.New("node-r2")},
					},
				},
			},
		},
		{
			gateEnabled: true,
			scenario: scenario{
				name: "gang child: minCount has to fit in a rack that no sibling holds",
				steps: []stepsframework.Step{
					{
						Name: "Create rack-1 with 4 CPU and rack-2 with 1 CPU",
						CreateNodes: []*v1.Node{
							makeNodeWithCPU("node-r1", "rack-1", "zone-1", "4"),
							makeNodeWithCPU("node-r2", "rack-2", "zone-1", "1"),
						},
					},
					{
						Name: "pg1 already runs one pod on rack-1, leaving 3 CPU free there",
						CreatePods: []*v1.Pod{
							makeAssignedGroupPod("existing", "pg1", "node-r1", "1"),
						},
					},
					{
						Name:                    "Create the root CompositePodGroup (Basic, one child per rack)",
						CreateCompositePodGroup: withChildrenConstraint(makeBasicCompositePodGroup("cpg-root", "", ""), "rack", 1),
					},
					{Name: "Create pg1", CreatePodGroup: makeGangPodGroupWithParent("pg1", "cpg-root", "", 1)},
					{Name: "Create pg2 (Gang, minCount=2)", CreatePodGroup: makeGangPodGroupWithParent("pg2", "cpg-root", "", 2)},
					{
						Name:       "Create pg2 pods, which fit together only on rack-1",
						CreatePods: []*v1.Pod{makePod("p1", "pg2"), makePod("p2", "pg2")},
					},
					{
						Name:                     "Verify no pg2 pod is scheduled: rack-1 is held by pg1 and rack-2 fits one pod",
						WaitForPodsUnschedulable: []string{"p1", "p2"},
					},
					{
						Name:        "Add rack-3 with 4 CPU",
						CreateNodes: []*v1.Node{makeNodeWithCPU("node-r3", "rack-3", "zone-1", "4")},
					},
					{
						Name:                 "Verify pg2 is scheduled",
						WaitForPodsScheduled: []string{"p1", "p2"},
					},
					{
						Name:              "Verify pg2 is on rack-3",
						VerifyAssignments: &stepsframework.VerifyAssignments{Pods: []string{"p1", "p2"}, Nodes: sets.New("node-r3")},
					},
				},
			},
		},
		{
			gateEnabled: true,
			scenario: scenario{
				name: "child restart: pods of a deleted child hold their rack until they are gone",
				steps: []stepsframework.Step{
					{
						Name: "Create 2 racks with 4 CPU each",
						CreateNodes: []*v1.Node{
							makeNodeWithCPU("node-r1", "rack-1", "zone-1", "4"),
							makeNodeWithCPU("node-r2", "rack-2", "zone-1", "4"),
						},
					},
					{
						Name: "pg-old runs a pod on rack-1 and pg-other runs one on rack-2",
						CreatePods: []*v1.Pod{
							makeAssignedGroupPod("old-0", "pg-old", "node-r1", "1"),
							makeAssignedGroupPod("other-0", "pg-other", "node-r2", "1"),
						},
					},
					{
						Name:                    "Create the root CompositePodGroup (Basic, one child per rack)",
						CreateCompositePodGroup: withChildrenConstraint(makeBasicCompositePodGroup("cpg-root", "", ""), "rack", 1),
					},
					{Name: "Create pg-old", CreatePodGroup: makeGangPodGroupWithParent("pg-old", "cpg-root", "", 1)},
					{Name: "Create pg-other", CreatePodGroup: makeGangPodGroupWithParent("pg-other", "cpg-root", "", 1)},
					{Name: "The controller deletes pg-old while its pod is still running", DeletePodGroup: "pg-old"},
					{Name: "Create the replacement pg-new", CreatePodGroup: makeGangPodGroupWithParent("pg-new", "cpg-root", "", 1)},
					{Name: "Create the replacement pod, which would fit on either rack", CreatePods: []*v1.Pod{makePod("new-0", "pg-new")}},
					{
						Name:                     "Verify the replacement waits: both racks are held",
						WaitForPodsUnschedulable: []string{"new-0"},
					},
					{Name: "The old pod is gone", DeletePods: []string{"old-0"}},
					{
						Name:                 "Verify the replacement is scheduled",
						WaitForPodsScheduled: []string{"new-0"},
					},
					{
						Name:              "Verify the replacement is on rack-1",
						VerifyAssignments: &stepsframework.VerifyAssignments{Pods: []string{"new-0"}, Nodes: sets.New("node-r1")},
					},
				},
			},
		},
		{
			gateEnabled: true,
			scenario: scenario{
				name: "nested: one child per zone, each child in a single rack",
				steps: []stepsframework.Step{
					{
						Name: "Create zone-1 with 2 racks and zone-2 with 1 rack, 2 CPU per rack",
						CreateNodes: []*v1.Node{
							makeNodeWithCPU("node-r1", "rack-1", "zone-1", "2"),
							makeNodeWithCPU("node-r2", "rack-2", "zone-1", "2"),
							makeNodeWithCPU("node-r3", "rack-3", "zone-2", "2"),
						},
					},
					{
						Name:                    "Create the root CompositePodGroup (Gang, minGroupCount=2, one child per zone)",
						CreateCompositePodGroup: withChildrenConstraint(makeGangCompositePodGroup("cpg-root", "", "", 2), "zone", 1),
					},
					{Name: "Create pg1, packed in one rack", CreatePodGroup: makeGangPodGroupWithParent("pg1", "cpg-root", "rack", 2)},
					{Name: "Create pg2, packed in one rack", CreatePodGroup: makeGangPodGroupWithParent("pg2", "cpg-root", "rack", 2)},
					{
						Name: "Create 2 pods of 1 CPU for each child. Both children would fit in zone-1 on separate racks",
						CreatePods: []*v1.Pod{
							makePod("p1", "pg1"), makePod("p2", "pg1"),
							makePod("p3", "pg2"), makePod("p4", "pg2"),
						},
					},
					{
						Name:                 "Verify all pods are scheduled",
						WaitForPodsScheduled: []string{"p1", "p2", "p3", "p4"},
					},
					{
						Name:                      "Verify pg1 is in one rack",
						VerifyAssignedInOneDomain: &stepsframework.VerifyAssignedInOneDomain{Pods: []string{"p1", "p2"}, TopologyKey: "rack"},
					},
					{
						Name:                      "Verify pg2 is in one rack",
						VerifyAssignedInOneDomain: &stepsframework.VerifyAssignedInOneDomain{Pods: []string{"p3", "p4"}, TopologyKey: "rack"},
					},
				},
			},
			distinctDomains: [][]string{{"p1", "p2"}, {"p3", "p4"}},
			distinctKey:     "zone",
		},
		{
			gateEnabled: true,
			scenario: scenario{
				name: "scale up: a new child waits for a free rack while running siblings stay put",
				steps: []stepsframework.Step{
					{
						Name: "Create 2 racks with 4 CPU each",
						CreateNodes: []*v1.Node{
							makeNodeWithCPU("node-r1", "rack-1", "zone-1", "4"),
							makeNodeWithCPU("node-r2", "rack-2", "zone-1", "4"),
						},
					},
					{
						Name:                    "Create the root CompositePodGroup (Basic, one child per rack)",
						CreateCompositePodGroup: withChildrenConstraint(makeBasicCompositePodGroup("cpg-root", "", ""), "rack", 1),
					},
					{Name: "Create pg1", CreatePodGroup: makeGangPodGroupWithParent("pg1", "cpg-root", "", 1)},
					{Name: "Create pg2", CreatePodGroup: makeGangPodGroupWithParent("pg2", "cpg-root", "", 1)},
					{Name: "Create one pod for each child", CreatePods: []*v1.Pod{makePod("p1", "pg1"), makePod("p2", "pg2")}},
					{
						Name:                 "Verify both children are scheduled",
						WaitForPodsScheduled: []string{"p1", "p2"},
					},
					{Name: "Scale up: create pg3", CreatePodGroup: makeGangPodGroupWithParent("pg3", "cpg-root", "", 1)},
					{Name: "Create its pod, which would fit on either rack", CreatePods: []*v1.Pod{makePod("p3", "pg3")}},
					{
						Name:                     "Verify pg3 waits: both racks are held",
						WaitForPodsUnschedulable: []string{"p3"},
					},
					{
						Name:        "Add a third rack",
						CreateNodes: []*v1.Node{makeNodeWithCPU("node-r3", "rack-3", "zone-1", "4")},
					},
					{
						Name:                 "Verify pg3 is scheduled",
						WaitForPodsScheduled: []string{"p3"},
					},
					{
						Name:              "Verify pg3 is on rack-3",
						VerifyAssignments: &stepsframework.VerifyAssignments{Pods: []string{"p3"}, Nodes: sets.New("node-r3")},
					},
				},
			},
			distinctDomains: [][]string{{"p1"}, {"p2"}, {"p3"}},
		},
		{
			gateEnabled: true,
			scenario: scenario{
				name: "preemption: a child preempts in a free rack instead of sharing the rack of its sibling",
				steps: []stepsframework.Step{
					{
						Name: "Create 2 racks with 4 CPU each",
						CreateNodes: []*v1.Node{
							makeNodeWithCPU("node-r1", "rack-1", "zone-1", "4"),
							makeNodeWithCPU("node-r2", "rack-2", "zone-1", "4"),
						},
					},
					{
						Name:       "Fill rack-2 with a low-priority pod. rack-1 still has room for both children",
						CreatePods: []*v1.Pod{makeAssignedPodWithPriority("low", "node-r2", "4", 10)},
					},
					{
						Name:                    "Create the root CompositePodGroup (Gang, minGroupCount=2, one child per rack)",
						CreateCompositePodGroup: withChildrenConstraint(makeGangCompositePodGroup("cpg-root", "", "", 2), "rack", 1),
					},
					{Name: "Create pg1", CreatePodGroup: makeGangPodGroupWithParent("pg1", "cpg-root", "", 2)},
					{Name: "Create pg2", CreatePodGroup: makeGangPodGroupWithParent("pg2", "cpg-root", "", 2)},
					{
						Name: "Create 2 pods of 1 CPU for each child",
						CreatePods: []*v1.Pod{
							makePod("p1-a", "pg1"), makePod("p1-b", "pg1"),
							makePod("p2-a", "pg2"), makePod("p2-b", "pg2"),
						},
					},
					{
						Name:               "Verify the low-priority pod is preempted",
						WaitForPodsRemoved: []string{"low"},
					},
					{
						Name:                 "Verify all pods are scheduled",
						WaitForPodsScheduled: []string{"p1-a", "p1-b", "p2-a", "p2-b"},
					},
				},
			},
			distinctDomains: [][]string{{"p1-a", "p1-b"}, {"p2-a", "p2-b"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
				features.CompositePodGroup:               true,
				features.GenericWorkload:                 true,
				features.TopologyAwareWorkloadScheduling: true,
				features.PodGroupTopologySpread:          tt.gateEnabled,
			})
			testCtx := schedulerutils.InitTestSchedulerWithNS(t, "cpg-child-placement",
				scheduler.WithPodMaxBackoffSeconds(0),
				scheduler.WithPodInitialBackoffSeconds(0),
			)
			if err := stepsframework.RunSteps(testCtx, t, testCtx.Namespace(), tt.steps); err != nil {
				t.Fatal(err)
			}
			distinctKey := tt.distinctKey
			if distinctKey == "" {
				distinctKey = "rack"
			}
			seen := map[string]string{}
			for _, group := range tt.distinctDomains {
				pod, err := testCtx.Client().CoreV1().Pods(testCtx.Namespace()).Get(testCtx, group[0], metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				node, err := testCtx.Client().CoreV1().Nodes().Get(testCtx, pod.Spec.NodeName, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				domain := node.Labels[distinctKey]
				if other, ok := seen[domain]; ok {
					t.Errorf("pods %v and %v share %s", group, other, domain)
				}
				seen[domain] = fmt.Sprint(group)
			}
		})
	}
}
