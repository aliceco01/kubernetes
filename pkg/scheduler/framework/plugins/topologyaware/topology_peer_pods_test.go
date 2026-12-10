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
	"k8s.io/utils/ptr"
)

func peersConstraintFor(key string, maxGroups int32, app string) schedulingv1beta1.TopologyConstraint {
	return schedulingv1beta1.TopologyConstraint{
		Key:                key,
		Scope:              ptr.To(schedulingv1beta1.TopologyConstraintScopePeers),
		MaxGroupsPerDomain: ptr.To(maxGroups),
		GroupSelector:      &metav1.LabelSelector{MatchLabels: map[string]string{"app": app}},
	}
}

func podsConstraintFor(key string, maxPods int32) schedulingv1beta1.TopologyConstraint {
	return schedulingv1beta1.TopologyConstraint{
		Key:              key,
		Scope:            ptr.To(schedulingv1beta1.TopologyConstraintScopePods),
		MaxPodsPerDomain: ptr.To(maxPods),
	}
}

// rootPodGroup returns a PodGroup without a parent. app is its "app" label, empty for none.
func rootPodGroup(name, app string, constraints ...schedulingv1beta1.TopologyConstraint) *schedulingv1beta1.PodGroup {
	w := st.MakePodGroup().Name(name).Namespace(testNamespace)
	if app != "" {
		w = w.Label("app", app)
	}
	pg := w.Obj()
	if len(constraints) > 0 {
		pg.Spec.SchedulingConstraints = &schedulingv1beta1.PodGroupSchedulingConstraints{Topology: constraints}
	}
	return pg
}

func labeled[T metav1.Object](obj T, app string) T {
	obj.SetLabels(map[string]string{"app": app})
	return obj
}

func TestGeneratePlacementsPeersScope(t *testing.T) {
	all := []string{"n1", "n2", "n3", "n4", "n5"}
	tests := map[string]struct {
		target             string
		podGroups          []*schedulingv1beta1.PodGroup
		compositePodGroups []*schedulingv1beta1.CompositePodGroup
		placedPods         []placedPod
		assumedPods        []placedPod
		disableGate        bool
		wantPlacementNodes map[string][]string
	}{
		"exclusive: domain held by a selected group is skipped": {
			target:             "a",
			podGroups:          []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", peersConstraintFor("rack", 1, "x")), rootPodGroup("b", "x")},
			placedPods:         []placedPod{{"b", "n1"}},
			wantPlacementNodes: map[string][]string{"r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}},
		},
		"a selected group assumed earlier in the same cycle holds its domain": {
			target:             "a",
			podGroups:          []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", peersConstraintFor("rack", 1, "x")), rootPodGroup("b", "x")},
			assumedPods:        []placedPod{{"b", "n3"}},
			wantPlacementNodes: map[string][]string{"r1": {"n1"}, "r2": {"n2"}, "r4": {"n4"}},
		},
		"a group the selector does not match holds no domain": {
			target:             "a",
			podGroups:          []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", peersConstraintFor("rack", 1, "x")), rootPodGroup("b", "y"), rootPodGroup("c", "")},
			placedPods:         []placedPod{{"b", "n1"}, {"c", "n2"}},
			wantPlacementNodes: map[string][]string{"r1": {"n1"}, "r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}},
		},
		"maxGroupsPerDomain 2: a domain with one selected group stays open": {
			target:             "a",
			podGroups:          []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", peersConstraintFor("block", 2, "x")), rootPodGroup("b", "x")},
			placedPods:         []placedPod{{"b", "n1"}},
			wantPlacementNodes: map[string][]string{"b1": {"n1", "n2"}, "b2": {"n3", "n4", "n5"}},
		},
		"maxGroupsPerDomain 2: a domain with two selected groups is full": {
			target:             "a",
			podGroups:          []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", peersConstraintFor("block", 2, "x")), rootPodGroup("b", "x"), rootPodGroup("c", "x")},
			placedPods:         []placedPod{{"b", "n1"}, {"c", "n2"}},
			wantPlacementNodes: map[string][]string{"b2": {"n3", "n4", "n5"}},
		},
		"Self on a finer key: placements per rack inside open blocks": {
			target:             "a",
			podGroups:          []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", selfConstraint("rack"), peersConstraintFor("block", 1, "x")), rootPodGroup("b", "x")},
			placedPods:         []placedPod{{"b", "n2"}},
			wantPlacementNodes: map[string][]string{"b2:r3": {"n3"}, "b2:r4": {"n4"}},
		},
		"group with running pods stays in its domain even when it is overfilled": {
			target:             "a",
			podGroups:          []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", peersConstraintFor("rack", 1, "x")), rootPodGroup("b", "x")},
			placedPods:         []placedPod{{"a", "n1"}, {"b", "n1"}},
			wantPlacementNodes: map[string][]string{"r1": {"n1"}},
		},
		"a group selected by another group stays out of its domain": {
			target:             "b",
			podGroups:          []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", peersConstraintFor("rack", 1, "x")), rootPodGroup("b", "x")},
			placedPods:         []placedPod{{"a", "n1"}},
			wantPlacementNodes: map[string][]string{initialChildTestPlacement: {"n2", "n3", "n4", "n5"}},
		},
		"a group not selected by another group is not restricted": {
			target:             "b",
			podGroups:          []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", peersConstraintFor("rack", 1, "x")), rootPodGroup("b", "y")},
			placedPods:         []placedPod{{"a", "n1"}},
			wantPlacementNodes: map[string][]string{initialChildTestPlacement: all},
		},
		"selected by a group with maxGroupsPerDomain 2: its domain is open while one place is left": {
			target:             "b",
			podGroups:          []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", peersConstraintFor("block", 2, "x")), rootPodGroup("b", "x")},
			placedPods:         []placedPod{{"a", "n1"}},
			wantPlacementNodes: map[string][]string{initialChildTestPlacement: all},
		},
		"selected by a group with maxGroupsPerDomain 2: its domain is closed when another selected group is there": {
			target:             "b",
			podGroups:          []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", peersConstraintFor("block", 2, "x")), rootPodGroup("b", "x"), rootPodGroup("c", "x")},
			placedPods:         []placedPod{{"a", "n1"}, {"c", "n2"}},
			wantPlacementNodes: map[string][]string{initialChildTestPlacement: {"n3", "n4", "n5"}},
		},
		"both groups select each other: all domains taken leaves no placement": {
			target: "c",
			podGroups: []*schedulingv1beta1.PodGroup{
				rootPodGroup("a", "x", peersConstraintFor("block", 1, "x")),
				rootPodGroup("b", "x", peersConstraintFor("block", 1, "x")),
				rootPodGroup("c", "x", peersConstraintFor("block", 1, "x")),
			},
			placedPods:         []placedPod{{"a", "n1"}, {"b", "n4"}},
			wantPlacementNodes: map[string][]string{},
		},
		"composite groups: a selected tree counts once and holds the domains of its leaves": {
			target: "cpg-a",
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{
				compositeWithConstraints("cpg-a", "", peersConstraintFor("block", 2, "x")),
				labeled(compositeWithConstraints("cpg-b", ""), "x"),
			},
			podGroups: []*schedulingv1beta1.PodGroup{
				childPodGroup("leaf-a", "cpg-a"),
				labeled(childPodGroup("leaf-b1", "cpg-b"), "x"),
				labeled(childPodGroup("leaf-b2", "cpg-b"), "x"),
			},
			placedPods:         []placedPod{{"leaf-b1", "n1"}, {"leaf-b2", "n2"}},
			wantPlacementNodes: map[string][]string{"b1": {"n1", "n2"}, "b2": {"n3", "n4", "n5"}},
		},
		"a selected ancestor is not counted against its own descendant": {
			target: "leaf1",
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{
				labeled(compositeWithConstraints("parent", ""), "x"),
			},
			podGroups: []*schedulingv1beta1.PodGroup{
				childPodGroup("leaf1", "parent", peersConstraintFor("rack", 1, "x")),
				childPodGroup("leaf2", "parent"),
			},
			placedPods:         []placedPod{{"leaf2", "n1"}},
			wantPlacementNodes: map[string][]string{"r1": {"n1"}, "r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}},
		},
		"gate disabled: stored Peers constraints are ignored": {
			target:             "a",
			disableGate:        true,
			podGroups:          []*schedulingv1beta1.PodGroup{rootPodGroup("a", "x", peersConstraintFor("rack", 1, "x")), rootPodGroup("b", "x", peersConstraintFor("rack", 1, "x"))},
			placedPods:         []placedPod{{"b", "n1"}},
			wantPlacementNodes: map[string][]string{initialChildTestPlacement: all},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
				features.GenericWorkload:                 true,
				features.TopologyAwareWorkloadScheduling: true,
				features.CompositePodGroup:               true,
				features.TopologyChildPlacement:          !tt.disableGate,
			})
			_, tCtx := ktesting.NewTestContext(t)
			snapshot := peerTestSnapshot(t, tt.podGroups, tt.compositePodGroups, tt.placedPods, tt.assumedPods)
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
			for _, node := range childPlacementNodes() {
				ni := framework.NewNodeInfo()
				ni.SetNode(node)
				placement.Nodes = append(placement.Nodes, ni)
			}

			result, status := pl.GeneratePlacements(tCtx, framework.NewCycleState(), target, placement)
			if !status.IsSuccess() {
				t.Fatalf("unexpected status: %v", status.AsError())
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

func peerTestSnapshot(t *testing.T, podGroups []*schedulingv1beta1.PodGroup, compositePodGroups []*schedulingv1beta1.CompositePodGroup, placedPods, assumedPods []placedPod) *cache.Snapshot {
	t.Helper()
	var pods []*v1.Pod
	for i, p := range placedPods {
		name := fmt.Sprintf("placed%d", i)
		pods = append(pods, st.MakePod().Name(name).UID(name).Namespace(testNamespace).Node(p.node).PodGroupName(p.podGroup).Obj())
	}
	for i, p := range assumedPods {
		name := fmt.Sprintf("assumed%d", i)
		pods = append(pods, st.MakePod().Name(name).UID(name).Namespace(testNamespace).PodGroupName(p.podGroup).Obj())
	}
	snapshot := cache.NewTestSnapshotWithPodGroups(pods, childPlacementNodes(), podGroups, compositePodGroups)
	if snapshot == nil {
		t.Fatal("failed to build snapshot")
	}
	for i, p := range assumedPods {
		pod := pods[len(placedPods)+i].DeepCopy()
		pod.Spec.NodeName = p.node
		podInfo, err := framework.NewPodInfo(pod)
		if err != nil {
			t.Fatal(err)
		}
		if err := snapshot.AssumePod(podInfo); err != nil {
			t.Fatalf("assuming pod: %v", err)
		}
	}
	return snapshot
}

func TestPodDomainLimit(t *testing.T) {
	tests := map[string]struct {
		podGroups   []*schedulingv1beta1.PodGroup
		placedPods  []placedPod
		assumedPods []placedPod
		disableGate bool
		// podGroup is the group of the pod being scheduled, empty for a pod without a group.
		podGroup string
		wantSkip bool
		// wantCodes is the Filter result per node.
		wantCodes map[string]fwk.Code
	}{
		"maxPodsPerDomain 1: racks with a pod of the group are full": {
			podGroups:  []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", podsConstraintFor("rack", 1))},
			placedPods: []placedPod{{"a", "n1"}, {"a", "n3"}},
			podGroup:   "a",
			wantCodes:  map[string]fwk.Code{"n1": fwk.Unschedulable, "n2": fwk.Success, "n3": fwk.Unschedulable, "n4": fwk.Success, "n5": fwk.UnschedulableAndUnresolvable},
		},
		"maxPodsPerDomain 2: a block with one pod stays open, with two it is full": {
			podGroups:  []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", podsConstraintFor("block", 2))},
			placedPods: []placedPod{{"a", "n1"}, {"a", "n2"}, {"a", "n3"}},
			podGroup:   "a",
			wantCodes:  map[string]fwk.Code{"n1": fwk.Unschedulable, "n2": fwk.Unschedulable, "n3": fwk.Success, "n4": fwk.Success, "n5": fwk.Success},
		},
		"a pod assumed earlier in the same cycle is counted": {
			podGroups:   []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", podsConstraintFor("rack", 1))},
			assumedPods: []placedPod{{"a", "n2"}},
			podGroup:    "a",
			wantCodes:   map[string]fwk.Code{"n1": fwk.Success, "n2": fwk.Unschedulable, "n3": fwk.Success, "n4": fwk.Success, "n5": fwk.UnschedulableAndUnresolvable},
		},
		"pods of other groups are not counted": {
			podGroups:  []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", podsConstraintFor("rack", 1)), rootPodGroup("b", "", podsConstraintFor("rack", 1))},
			placedPods: []placedPod{{"b", "n1"}},
			podGroup:   "a",
			wantCodes:  map[string]fwk.Code{"n1": fwk.Success, "n2": fwk.Success, "n3": fwk.Success, "n4": fwk.Success, "n5": fwk.UnschedulableAndUnresolvable},
		},
		"group without a Pods constraint is skipped": {
			podGroups: []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", selfConstraint("rack"))},
			podGroup:  "a",
			wantSkip:  true,
		},
		"pod without a group is skipped": {
			podGroups: []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", podsConstraintFor("rack", 1))},
			wantSkip:  true,
		},
		"gate disabled: a stored Pods constraint is ignored": {
			podGroups:   []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", podsConstraintFor("rack", 1))},
			placedPods:  []placedPod{{"a", "n1"}},
			disableGate: true,
			podGroup:    "a",
			wantSkip:    true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
				features.GenericWorkload:                 true,
				features.TopologyAwareWorkloadScheduling: true,
				features.CompositePodGroup:               true,
				features.TopologyChildPlacement:          !tt.disableGate,
			})
			_, tCtx := ktesting.NewTestContext(t)
			snapshot := peerTestSnapshot(t, tt.podGroups, nil, tt.placedPods, tt.assumedPods)
			fh, err := runtime.NewFramework(tCtx, nil, nil, runtime.WithSnapshotSharedLister(snapshot))
			if err != nil {
				t.Fatal(err)
			}
			pl, err := New(tCtx, nil, fh, feature.NewSchedulerFeaturesFromGates(utilfeature.DefaultFeatureGate))
			if err != nil {
				t.Fatalf("failed when creating plugin: %v", err)
			}

			w := st.MakePod().Name("incoming").UID("incoming").Namespace(testNamespace)
			if tt.podGroup != "" {
				w = w.PodGroupName(tt.podGroup)
			}
			pod := w.Obj()
			state := framework.NewCycleState()
			_, status := pl.PreFilter(tCtx, state, pod, nil)
			if tt.wantSkip {
				if !status.IsSkip() {
					t.Fatalf("expected Skip, got %v", status)
				}
				return
			}
			if !status.IsSuccess() {
				t.Fatalf("unexpected PreFilter status: %v", status.AsError())
			}
			got := make(map[string]fwk.Code)
			for _, node := range childPlacementNodes() {
				nodeInfo, err := snapshot.NodeInfos().Get(node.Name)
				if err != nil {
					t.Fatal(err)
				}
				got[node.Name] = pl.Filter(tCtx, state, pod, nodeInfo).Code()
			}
			if diff := cmp.Diff(tt.wantCodes, got); diff != "" {
				t.Errorf("unexpected Filter results (-want,+got):\n%s", diff)
			}
		})
	}
}

// Removing a pod of the group from a full domain opens it, as preemption evaluates, and adding it back closes it.
func TestPodDomainLimitAddRemovePod(t *testing.T) {
	featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
		features.GenericWorkload:                 true,
		features.TopologyAwareWorkloadScheduling: true,
		features.CompositePodGroup:               true,
		features.TopologyChildPlacement:          true,
	})
	_, tCtx := ktesting.NewTestContext(t)
	podGroups := []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", podsConstraintFor("rack", 1)), rootPodGroup("b", "")}
	snapshot := peerTestSnapshot(t, podGroups, nil, []placedPod{{"a", "n1"}, {"b", "n1"}}, nil)
	fh, err := runtime.NewFramework(tCtx, nil, nil, runtime.WithSnapshotSharedLister(snapshot))
	if err != nil {
		t.Fatal(err)
	}
	pl, err := New(tCtx, nil, fh, feature.NewSchedulerFeaturesFromGates(utilfeature.DefaultFeatureGate))
	if err != nil {
		t.Fatal(err)
	}
	pod := st.MakePod().Name("incoming").UID("incoming").Namespace(testNamespace).PodGroupName("a").Obj()
	state := framework.NewCycleState()
	if _, status := pl.PreFilter(tCtx, state, pod, nil); !status.IsSuccess() {
		t.Fatalf("unexpected PreFilter status: %v", status.AsError())
	}
	n1, err := snapshot.NodeInfos().Get("n1")
	if err != nil {
		t.Fatal(err)
	}
	var sameGroup, otherGroup fwk.PodInfo
	for _, pi := range n1.GetPods() {
		if *pi.GetPod().Spec.SchedulingGroup.PodGroupName == "a" {
			sameGroup = pi
		} else {
			otherGroup = pi
		}
	}
	if code := pl.Filter(tCtx, state, pod, n1).Code(); code != fwk.Unschedulable {
		t.Fatalf("expected n1 to be full, got %v", code)
	}
	if status := pl.RemovePod(tCtx, state, pod, otherGroup, n1); !status.IsSuccess() {
		t.Fatal(status.AsError())
	}
	if code := pl.Filter(tCtx, state, pod, n1).Code(); code != fwk.Unschedulable {
		t.Errorf("removing a pod of another group must not open the domain, got %v", code)
	}
	cloned := state.Clone()
	if status := pl.RemovePod(tCtx, cloned, pod, sameGroup, n1); !status.IsSuccess() {
		t.Fatal(status.AsError())
	}
	if code := pl.Filter(tCtx, cloned, pod, n1).Code(); code != fwk.Success {
		t.Errorf("expected n1 to be open after removing the pod of the group, got %v", code)
	}
	if code := pl.Filter(tCtx, state, pod, n1).Code(); code != fwk.Unschedulable {
		t.Errorf("the original state must not change with its clone, got %v", code)
	}
	if status := pl.AddPod(tCtx, cloned, pod, sameGroup, n1); !status.IsSuccess() {
		t.Fatal(status.AsError())
	}
	if code := pl.Filter(tCtx, cloned, pod, n1).Code(); code != fwk.Unschedulable {
		t.Errorf("expected n1 to be full again, got %v", code)
	}
}

type testPodGroupManager struct {
	*cache.Snapshot
}

func (testPodGroupManager) FindRootGroup(fwk.EntityKey) (*fwk.GenericPodGroup, error) {
	return nil, nil
}

func TestSignPod(t *testing.T) {
	tests := map[string]struct {
		podGroup     string
		disableGate  bool
		wantSignable bool
		wantFragment *podsConstraintSignature
	}{
		"pod without a group":             {wantSignable: true},
		"group without a Pods constraint": {podGroup: "plain", wantSignable: true},
		"group with a Pods constraint": {podGroup: "limited", wantSignable: true,
			wantFragment: &podsConstraintSignature{Namespace: testNamespace, PodGroup: "limited", Key: "rack", MaxPodsPerDomain: 1}},
		"another group with the same constraint signs differently": {podGroup: "limited-2", wantSignable: true,
			wantFragment: &podsConstraintSignature{Namespace: testNamespace, PodGroup: "limited-2", Key: "rack", MaxPodsPerDomain: 1}},
		"group that is not in the cache":             {podGroup: "unknown"},
		"gate disabled: Pods constraint is not read": {podGroup: "limited", disableGate: true, wantSignable: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
				features.GenericWorkload:                 true,
				features.TopologyAwareWorkloadScheduling: true,
				features.CompositePodGroup:               true,
				features.TopologyChildPlacement:          !tt.disableGate,
			})
			_, tCtx := ktesting.NewTestContext(t)
			podGroups := []*schedulingv1beta1.PodGroup{rootPodGroup("plain", "", selfConstraint("rack")), rootPodGroup("limited", "", podsConstraintFor("rack", 1)), rootPodGroup("limited-2", "", podsConstraintFor("rack", 1))}
			snapshot := peerTestSnapshot(t, podGroups, nil, nil, nil)
			fh, err := runtime.NewFramework(tCtx, nil, nil, runtime.WithSnapshotSharedLister(snapshot), runtime.WithPodGroupManager(testPodGroupManager{snapshot}))
			if err != nil {
				t.Fatal(err)
			}
			pl, err := New(tCtx, nil, fh, feature.NewSchedulerFeaturesFromGates(utilfeature.DefaultFeatureGate))
			if err != nil {
				t.Fatal(err)
			}
			w := st.MakePod().Name("p").UID("p").Namespace(testNamespace)
			if tt.podGroup != "" {
				w = w.PodGroupName(tt.podGroup)
			}
			fragments, status := pl.SignPod(tCtx, w.Obj())
			if status.IsSuccess() != tt.wantSignable {
				t.Errorf("expected signable=%v, got status %v", tt.wantSignable, status)
			}
			var want []fwk.SignFragment
			if tt.wantFragment != nil {
				want = []fwk.SignFragment{{Key: fwk.PodsConstraintSignerName, Value: *tt.wantFragment}}
			}
			if diff := cmp.Diff(want, fragments); diff != "" {
				t.Errorf("unexpected fragments (-want,+got):\n%s", diff)
			}
		})
	}
}
