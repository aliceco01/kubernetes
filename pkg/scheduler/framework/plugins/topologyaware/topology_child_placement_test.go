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

package topologyaware

import (
	"fmt"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	v1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/ktesting"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/scheduler/backend/cache"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
)

const testNamespace = "default"

func childrenConstraint(key string, maxGroups int32) schedulingv1beta1.PodGroupTopologySpreadConstraint {
	return schedulingv1beta1.PodGroupTopologySpreadConstraint{
		Type:               schedulingv1beta1.PodGroupTopologySpreadChildGroups,
		Key:                key,
		MaxGroupsPerDomain: ptr.To(maxGroups),
	}
}

func selfConstraint(key string) schedulingv1beta1.TopologyConstraint {
	return schedulingv1beta1.TopologyConstraint{Key: key}
}

// splitConstraints sorts constraints into the topology and the topologySpread list by their type.
func splitConstraints(constraints []any) ([]schedulingv1beta1.TopologyConstraint, []schedulingv1beta1.PodGroupTopologySpreadConstraint) {
	var topology []schedulingv1beta1.TopologyConstraint
	var topologySpread []schedulingv1beta1.PodGroupTopologySpreadConstraint
	for _, c := range constraints {
		switch c := c.(type) {
		case schedulingv1beta1.TopologyConstraint:
			topology = append(topology, c)
		case schedulingv1beta1.PodGroupTopologySpreadConstraint:
			topologySpread = append(topologySpread, c)
		default:
			panic(fmt.Sprintf("unexpected constraint type %T", c))
		}
	}
	return topology, topologySpread
}

func compositeWithConstraints(name, parent string, constraints ...any) *schedulingv1beta1.CompositePodGroup {
	w := st.MakeCompositePodGroup().Name(name).Namespace(testNamespace)
	if parent != "" {
		w = w.ParentCompositePodGroup(parent)
	}
	cpg := w.Obj()
	if len(constraints) > 0 {
		topology, topologySpread := splitConstraints(constraints)
		cpg.Spec.SchedulingConstraints = &schedulingv1beta1.CompositePodGroupSchedulingConstraints{Topology: topology, TopologySpread: topologySpread}
	}
	return cpg
}

func childPodGroup(name, parent string, constraints ...any) *schedulingv1beta1.PodGroup {
	pg := st.MakePodGroup().Name(name).Namespace(testNamespace).ParentCompositePodGroup(parent).Obj()
	if len(constraints) > 0 {
		topology, topologySpread := splitConstraints(constraints)
		pg.Spec.SchedulingConstraints = &schedulingv1beta1.PodGroupSchedulingConstraints{Topology: topology, TopologySpread: topologySpread}
	}
	return pg
}

// Nodes in two blocks with two racks each, plus one node without a rack label.
func childPlacementNodes() []*v1.Node {
	return []*v1.Node{
		st.MakeNode().Name("n1").Label("block", "b1").Label("rack", "r1").Obj(),
		st.MakeNode().Name("n2").Label("block", "b1").Label("rack", "r2").Obj(),
		st.MakeNode().Name("n3").Label("block", "b2").Label("rack", "r3").Obj(),
		st.MakeNode().Name("n4").Label("block", "b2").Label("rack", "r4").Obj(),
		st.MakeNode().Name("n5").Label("block", "b2").Obj(),
	}
}

type placedPod struct {
	podGroup string
	node     string
}

func TestGeneratePlacementsChildLimit(t *testing.T) {
	tests := map[string]struct {
		// target is the group placements are generated for. It must be one of podGroups or compositePodGroups.
		target             string
		podGroups          []*schedulingv1beta1.PodGroup
		compositePodGroups []*schedulingv1beta1.CompositePodGroup
		placedPods         []placedPod
		assumedPods        []placedPod
		disableGate        bool
		wantPlacementNodes map[string][]string
		wantStatus         fwk.Code
	}{
		"exclusive: domain held by a sibling is skipped": {
			target:             "pg2",
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{compositeWithConstraints("parent", "", childrenConstraint("rack", 1))},
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("pg1", "parent"), childPodGroup("pg2", "parent")},
			placedPods:         []placedPod{{"pg1", "n1"}},
			wantPlacementNodes: map[string][]string{"r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}},
		},
		"exclusive: sibling assumed earlier in the same cycle holds its domain": {
			target:             "pg2",
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{compositeWithConstraints("parent", "", childrenConstraint("rack", 1))},
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("pg1", "parent"), childPodGroup("pg2", "parent")},
			assumedPods:        []placedPod{{"pg1", "n3"}},
			wantPlacementNodes: map[string][]string{"r1": {"n1"}, "r2": {"n2"}, "r4": {"n4"}},
		},
		"maxGroupsPerDomain 2: a domain with one sibling stays open": {
			target:             "pg3",
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{compositeWithConstraints("parent", "", childrenConstraint("block", 2))},
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("pg1", "parent"), childPodGroup("pg2", "parent"), childPodGroup("pg3", "parent")},
			placedPods:         []placedPod{{"pg1", "n1"}, {"pg2", "n3"}},
			wantPlacementNodes: map[string][]string{"b1": {"n1", "n2"}, "b2": {"n3", "n4", "n5"}},
		},
		"maxGroupsPerDomain 2: a domain with two siblings is full": {
			target:             "pg3",
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{compositeWithConstraints("parent", "", childrenConstraint("block", 2))},
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("pg1", "parent"), childPodGroup("pg2", "parent"), childPodGroup("pg3", "parent")},
			placedPods:         []placedPod{{"pg1", "n1"}, {"pg2", "n2"}},
			wantPlacementNodes: map[string][]string{"b2": {"n3", "n4", "n5"}},
		},
		"co-located child on a finer key: placements per rack inside open blocks": {
			target:             "pg2",
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{compositeWithConstraints("parent", "", childrenConstraint("block", 1))},
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("pg1", "parent"), childPodGroup("pg2", "parent", selfConstraint("rack"))},
			placedPods:         []placedPod{{"pg1", "n2"}},
			wantPlacementNodes: map[string][]string{"b2:r3": {"n3"}, "b2:r4": {"n4"}},
		},
		"co-located child on the same key: one placement per open rack": {
			target:             "pg2",
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{compositeWithConstraints("parent", "", childrenConstraint("rack", 1))},
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("pg1", "parent"), childPodGroup("pg2", "parent", selfConstraint("rack"))},
			placedPods:         []placedPod{{"pg1", "n4"}},
			wantPlacementNodes: map[string][]string{"r1": {"n1"}, "r2": {"n2"}, "r3": {"n3"}},
		},
		"group with running pods stays in its own domain and does not count itself": {
			target:             "pg2",
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{compositeWithConstraints("parent", "", childrenConstraint("rack", 1))},
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("pg1", "parent"), childPodGroup("pg2", "parent")},
			placedPods:         []placedPod{{"pg1", "n1"}, {"pg2", "n2"}},
			wantPlacementNodes: map[string][]string{"r2": {"n2"}},
		},
		"sibling pods on nodes without the label hold no domain": {
			target:             "pg2",
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{compositeWithConstraints("parent", "", childrenConstraint("rack", 1))},
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("pg1", "parent"), childPodGroup("pg2", "parent")},
			placedPods:         []placedPod{{"pg1", "n5"}},
			wantPlacementNodes: map[string][]string{"r1": {"n1"}, "r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}},
		},
		"sibling composite group counts once for all its descendants": {
			target: "cpg2",
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{
				compositeWithConstraints("parent", "", childrenConstraint("block", 1)),
				compositeWithConstraints("cpg1", "parent"),
				compositeWithConstraints("cpg2", "parent"),
			},
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("leaf1", "cpg1"), childPodGroup("leaf2", "cpg1"), childPodGroup("leaf3", "cpg2")},
			placedPods:         []placedPod{{"leaf1", "n1"}, {"leaf2", "n2"}},
			wantPlacementNodes: map[string][]string{"b2": {"n3", "n4", "n5"}},
		},
		"parent with only a child limit does not constrain itself": {
			target:             "parent",
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{compositeWithConstraints("parent", "", childrenConstraint("rack", 1))},
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("pg1", "parent")},
			wantPlacementNodes: map[string][]string{initialChildTestPlacement: {"n1", "n2", "n3", "n4", "n5"}},
		},
		"parent with a topology constraint and a child limit co-locates itself on the topology key": {
			target:             "parent",
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{compositeWithConstraints("parent", "", selfConstraint("block"), childrenConstraint("rack", 1))},
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("pg1", "parent")},
			wantPlacementNodes: map[string][]string{"b1": {"n1", "n2"}, "b2": {"n3", "n4", "n5"}},
		},
		"gate disabled: stored child limit is ignored": {
			target:             "pg2",
			disableGate:        true,
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{compositeWithConstraints("parent", "", childrenConstraint("rack", 1))},
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("pg1", "parent"), childPodGroup("pg2", "parent")},
			placedPods:         []placedPod{{"pg1", "n1"}},
			wantPlacementNodes: map[string][]string{initialChildTestPlacement: {"n1", "n2", "n3", "n4", "n5"}},
		},
		// Possible for pods scheduled while the feature gate was off.
		"group with pods in two domains of the child limit key is unschedulable": {
			target:             "pg1",
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{compositeWithConstraints("parent", "", childrenConstraint("rack", 1))},
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("pg1", "parent")},
			placedPods:         []placedPod{{"pg1", "n1"}, {"pg1", "n2"}},
			wantStatus:         fwk.Unschedulable,
		},
		"own pod on a node without the label does not pin the group": {
			target:             "pg1",
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{compositeWithConstraints("parent", "", childrenConstraint("rack", 1))},
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("pg1", "parent")},
			placedPods:         []placedPod{{"pg1", "n5"}},
			wantPlacementNodes: map[string][]string{"r1": {"n1"}, "r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}},
		},
		"own pod on a node missing from the snapshot does not pin the group": {
			target:             "pg1",
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{compositeWithConstraints("parent", "", childrenConstraint("rack", 1))},
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("pg1", "parent")},
			placedPods:         []placedPod{{"pg1", "deleted-node"}},
			wantPlacementNodes: map[string][]string{"r1": {"n1"}, "r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}},
		},
		"own pods in one domain and on a node without the label pin the group to that domain": {
			target:             "pg1",
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{compositeWithConstraints("parent", "", childrenConstraint("rack", 1))},
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("pg1", "parent")},
			placedPods:         []placedPod{{"pg1", "n5"}, {"pg1", "n3"}, {"pg1", "deleted-node"}},
			wantPlacementNodes: map[string][]string{"r3": {"n3"}},
		},
		"all domains taken: no placements": {
			target:             "pg3",
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{compositeWithConstraints("parent", "", childrenConstraint("block", 1))},
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("pg1", "parent"), childPodGroup("pg2", "parent"), childPodGroup("pg3", "parent")},
			placedPods:         []placedPod{{"pg1", "n1"}, {"pg2", "n4"}},
			wantPlacementNodes: map[string][]string{},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
				features.GenericWorkload:                 true,
				features.TopologyAwareWorkloadScheduling: true,
				features.CompositePodGroup:               true,
				features.PodGroupTopologySpread:          !tt.disableGate,
			})
			_, tCtx := ktesting.NewTestContext(t)

			nodes := childPlacementNodes()
			var pods []*v1.Pod
			for i, p := range tt.placedPods {
				name := fmt.Sprintf("placed%d", i)
				pods = append(pods, st.MakePod().Name(name).UID(name).Namespace(testNamespace).Node(p.node).PodGroupName(p.podGroup).Obj())
			}
			for i, p := range tt.assumedPods {
				// Unscheduled in the snapshot, assumed below the way the PodGroup algorithm assumes earlier siblings.
				name := fmt.Sprintf("assumed%d", i)
				pods = append(pods, st.MakePod().Name(name).UID(name).Namespace(testNamespace).PodGroupName(p.podGroup).Obj())
			}

			snapshot := cache.NewTestSnapshotWithPodGroups(pods, nodes, tt.podGroups, tt.compositePodGroups)
			if snapshot == nil {
				t.Fatal("failed to build snapshot")
			}
			for i, p := range tt.assumedPods {
				pod := pods[len(tt.placedPods)+i].DeepCopy()
				pod.Spec.NodeName = p.node
				podInfo, err := framework.NewPodInfo(pod)
				if err != nil {
					t.Fatal(err)
				}
				if err := snapshot.AssumePod(podInfo); err != nil {
					t.Fatalf("assuming pod: %v", err)
				}
			}

			fh, err := runtime.NewFramework(tCtx, nil, nil, runtime.WithSnapshotSharedLister(snapshot))
			if err != nil {
				t.Fatal(err)
			}
			pl, err := New(tCtx, nil, fh, feature.NewSchedulerFeaturesFromGates(utilfeature.DefaultFeatureGate))
			if err != nil {
				t.Fatalf("failed when creating plugin: %v", err)
			}

			var target fwk.PodGroupInfo
			if i := slices.IndexFunc(tt.podGroups, func(pg *schedulingv1beta1.PodGroup) bool { return pg.Name == tt.target }); i >= 0 {
				target = makePodGroupInfoFromPG(tt.podGroups[i])
			} else if i := slices.IndexFunc(tt.compositePodGroups, func(cpg *schedulingv1beta1.CompositePodGroup) bool { return cpg.Name == tt.target }); i >= 0 {
				target = makePodGroupInfoFromCPG(tt.compositePodGroups[i])
			} else {
				t.Fatalf("target %q not found", tt.target)
			}

			placement := &fwk.Placement{Name: initialChildTestPlacement}
			for _, node := range nodes {
				ni := framework.NewNodeInfo()
				ni.SetNode(node)
				placement.Nodes = append(placement.Nodes, ni)
			}

			result, status := pl.GeneratePlacements(tCtx, framework.NewCycleState(), target, placement)
			if status.Code() != tt.wantStatus {
				t.Fatalf("expected status %v, got %v", tt.wantStatus, status.AsError())
			}
			if !status.IsSuccess() {
				return
			}
			got := make(map[string][]string)
			for _, p := range result.Placements {
				for _, n := range p.Nodes {
					got[p.Name] = append(got[p.Name], n.Node().Name)
				}
				slices.Sort(got[p.Name])
			}
			if diff := cmp.Diff(tt.wantPlacementNodes, got, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("unexpected placements (-want,+got):\n%s", diff)
			}
		})
	}
}

const initialChildTestPlacement = "parent-placement"

func TestEventsToRegister(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("PodGroupTopologySpread=%v", enabled), func(t *testing.T) {
			_, tCtx := ktesting.NewTestContext(t)
			fh, err := runtime.NewFramework(tCtx, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			pl, err := New(tCtx, nil, fh, feature.Features{EnablePodGroupTopologySpread: enabled})
			if err != nil {
				t.Fatal(err)
			}
			events, err := pl.EventsToRegister(tCtx)
			if err != nil {
				t.Fatal(err)
			}
			got := make([]fwk.ClusterEvent, 0, len(events))
			for _, e := range events {
				got = append(got, e.Event)
			}
			want := []fwk.ClusterEvent{{Resource: fwk.Node, ActionType: fwk.Add | fwk.UpdateNodeLabel}}
			if enabled {
				want = append(want,
					fwk.ClusterEvent{Resource: fwk.AssignedPod, ActionType: fwk.Delete},
					fwk.ClusterEvent{Resource: fwk.PodGroup, ActionType: fwk.Add | fwk.Update | fwk.Delete},
					fwk.ClusterEvent{Resource: fwk.CompositePodGroup, ActionType: fwk.Add | fwk.Update | fwk.Delete},
				)
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("unexpected events (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestIsSchedulableAfterAssignedPodDeleted(t *testing.T) {
	groupPod := func(name, namespace, group string) *v1.Pod {
		return st.MakePod().Name(name).UID(name).Namespace(namespace).Node("n1").PodGroupName(group).Obj()
	}
	pending := st.MakePod().Name("pending").Namespace("ns").PodGroupName("pg-new").Obj()

	tests := []struct {
		name    string
		deleted interface{}
		want    fwk.QueueingHint
		wantErr bool
	}{
		{name: "pod of a sibling group", deleted: groupPod("sibling-0", "ns", "pg-old"), want: fwk.Queue},
		{name: "pod of the group itself, which pinned it to a domain", deleted: groupPod("own-0", "ns", "pg-new"), want: fwk.Queue},
		{name: "pod of a group in another namespace", deleted: groupPod("other-0", "other", "pg-old"), want: fwk.QueueSkip},
		{name: "pod without a pod group", deleted: st.MakePod().Name("plain").Namespace("ns").Node("n1").Obj(), want: fwk.QueueSkip},
		{name: "unexpected object", deleted: "not a pod", want: fwk.Queue, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, _ := ktesting.NewTestContext(t)
			pl := &TopologyPlacement{enablePodGroupTopologySpread: true}
			got, err := pl.isSchedulableAfterAssignedPodDeleted(logger, pending, tt.deleted, nil)
			if (err != nil) != tt.wantErr {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("hint = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestIsSchedulableAfterGroupChanged(t *testing.T) {
	pending := st.MakePod().Name("pending").Namespace("ns").PodGroupName("pg-new").Obj()
	podGroup := func(namespace string, labels map[string]string) metav1.Object {
		pg := st.MakePodGroup().Name("pg-old").Namespace(namespace).Obj()
		pg.Labels = labels
		return pg
	}
	compositePodGroup := func(namespace string, labels map[string]string) metav1.Object {
		cpg := st.MakeCompositePodGroup().Name("cpg-old").Namespace(namespace).Obj()
		cpg.Labels = labels
		return cpg
	}
	x := map[string]string{"app": "x"}
	y := map[string]string{"app": "y"}

	kinds := map[string]func(namespace string, labels map[string]string) metav1.Object{
		"PodGroup":          podGroup,
		"CompositePodGroup": compositePodGroup,
	}
	tests := []struct {
		name string
		// newLabels is nil for a delete event.
		namespace string
		// added is set for an add event, which has no old object.
		added     bool
		oldLabels map[string]string
		newLabels *map[string]string
		want      fwk.QueueingHint
	}{
		{name: "added", namespace: "ns", added: true, newLabels: &x, want: fwk.Queue},
		{name: "added without labels", namespace: "ns", added: true, newLabels: &map[string]string{}, want: fwk.Queue},
		{name: "added in another namespace", namespace: "other", added: true, newLabels: &x, want: fwk.QueueSkip},
		{name: "labels changed", namespace: "ns", oldLabels: x, newLabels: &y, want: fwk.Queue},
		{name: "label added", namespace: "ns", oldLabels: nil, newLabels: &x, want: fwk.Queue},
		{name: "label removed", namespace: "ns", oldLabels: x, newLabels: &map[string]string{}, want: fwk.Queue},
		{name: "labels unchanged", namespace: "ns", oldLabels: x, newLabels: &x, want: fwk.QueueSkip},
		{name: "no labels before and after", namespace: "ns", oldLabels: nil, newLabels: &map[string]string{}, want: fwk.QueueSkip},
		{name: "deleted", namespace: "ns", oldLabels: x, want: fwk.Queue},
		{name: "labels changed in another namespace", namespace: "other", oldLabels: x, newLabels: &y, want: fwk.QueueSkip},
		{name: "deleted in another namespace", namespace: "other", oldLabels: x, want: fwk.QueueSkip},
	}
	for kind, makeGroup := range kinds {
		for _, tt := range tests {
			t.Run(kind+"/"+tt.name, func(t *testing.T) {
				logger, _ := ktesting.NewTestContext(t)
				pl := &TopologyPlacement{enablePodGroupTopologySpread: true}
				// The scheduler passes an untyped nil as the new object of a delete event.
				var newObj interface{}
				if tt.newLabels != nil {
					newObj = makeGroup(tt.namespace, *tt.newLabels)
				}
				// It also passes an untyped nil as the old object of an add event.
				var oldObj interface{}
				if !tt.added {
					oldObj = makeGroup(tt.namespace, tt.oldLabels)
				}
				got, err := pl.isSchedulableAfterGroupChanged(logger, pending, oldObj, newObj)
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if got != tt.want {
					t.Errorf("hint = %v, want %v", got, tt.want)
				}
			})
		}
	}
}
