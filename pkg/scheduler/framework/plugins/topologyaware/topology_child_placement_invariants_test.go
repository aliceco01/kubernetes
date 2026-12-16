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
	"context"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	v1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/klog/v2"
	"k8s.io/ktesting"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/scheduler/backend/cache"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	"k8s.io/kubernetes/pkg/scheduler/metrics"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
)

// childPlacementCache drives the scheduler cache through the same calls the event handlers make,
// so the snapshot the plugin reads is built the way it is in a running scheduler.
type childPlacementCache struct {
	t      *testing.T
	logger klog.Logger
	cache  cache.Cache
}

func newChildPlacementCache(t *testing.T, gateOn bool) (*childPlacementCache, context.Context) {
	featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
		features.GenericWorkload:                 true,
		features.TopologyAwareWorkloadScheduling: true,
		features.CompositePodGroup:               true,
		features.PodGroupTopologySpread:          gateOn,
	})
	metrics.Register()
	logger, tCtx := ktesting.NewTestContext(t)
	c := &childPlacementCache{t: t, logger: logger, cache: cache.New(tCtx, nil, true, true)}
	for _, n := range childPlacementNodes() {
		c.cache.AddNode(logger, n)
	}
	return c, tCtx
}

func (c *childPlacementCache) addComposite(cpg *schedulingv1beta1.CompositePodGroup) {
	c.cache.AddGenericPodGroup(fwk.NewGenericCompositePodGroup(cpg))
}

func (c *childPlacementCache) addPodGroup(pg *schedulingv1beta1.PodGroup) {
	c.cache.AddGenericPodGroup(fwk.NewGenericPodGroup(pg))
}

func (c *childPlacementCache) removePodGroup(pg *schedulingv1beta1.PodGroup) {
	c.cache.RemoveGenericPodGroup(c.logger, fwk.NewGenericPodGroup(pg))
}

// bindPod adds a pod that is already bound, as the informer delivers it.
func (c *childPlacementCache) bindPod(name, podGroup, node string) *v1.Pod {
	pod := st.MakePod().Name(name).UID(name).Namespace(testNamespace).Node(node).PodGroupName(podGroup).Obj()
	if err := c.cache.AddPod(c.logger, pod); err != nil {
		c.t.Fatalf("adding pod %s: %v", name, err)
	}
	return pod
}

// generate builds a snapshot from the cache and generates placements for target over all nodes.
func (c *childPlacementCache) generate(tCtx context.Context, target fwk.PodGroupInfo) (map[string][]string, *fwk.Status) {
	snapshot := cache.NewEmptySnapshot()
	if err := c.cache.UpdateSnapshot(c.logger, snapshot); err != nil {
		c.t.Fatalf("updating snapshot: %v", err)
	}
	fh, err := runtime.NewFramework(tCtx, nil, nil, runtime.WithSnapshotSharedLister(snapshot))
	if err != nil {
		c.t.Fatal(err)
	}
	pl, err := New(tCtx, nil, fh, feature.NewSchedulerFeaturesFromGates(utilfeature.DefaultFeatureGate))
	if err != nil {
		c.t.Fatal(err)
	}
	placement := &fwk.Placement{Name: initialChildTestPlacement}
	for _, node := range childPlacementNodes() {
		ni := framework.NewNodeInfo()
		ni.SetNode(node)
		placement.Nodes = append(placement.Nodes, ni)
	}
	result, status := pl.GeneratePlacements(tCtx, framework.NewCycleState(), target, placement)
	if !status.IsSuccess() {
		return nil, status
	}
	got := make(map[string][]string)
	for _, p := range result.Placements {
		for _, n := range p.Nodes {
			got[p.Name] = append(got[p.Name], n.Node().Name)
		}
		slices.Sort(got[p.Name])
	}
	return got, status
}

func diffPlacements(want, got map[string][]string) string {
	return cmp.Diff(want, got, cmpopts.EquateEmpty())
}

// Invariant I3: a domain stays held while any pod of a sibling is in the scheduler cache,
// including after the sibling's PodGroup object is deleted and its pods are still terminating.
// This is the LWS group restart and JobSet Job recreation path. Inter-pod anti-affinity, which
// the controllers use today, counts those pods, so the native constraint must not be weaker.
func TestChildPlacementInvariant_DeletedSiblingWithRemainingPodsHoldsDomain(t *testing.T) {
	c, tCtx := newChildPlacementCache(t, true)
	parent := compositeWithConstraints("parent", "", childrenConstraint("rack", 1))
	old := childPodGroup("pg-old", "parent")
	replacement := childPodGroup("pg-new", "parent")

	c.addComposite(parent)
	c.addPodGroup(old)
	c.addPodGroup(replacement)
	c.bindPod("old-0", old.Name, "n1")

	// The controller deletes the old group. Its pod is still in the cache until it terminates.
	c.removePodGroup(old)

	got, status := c.generate(tCtx, makePodGroupInfoFromPG(replacement))
	if !status.IsSuccess() {
		t.Fatalf("unexpected status: %v", status.AsError())
	}
	want := map[string][]string{"r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}}
	if diff := diffPlacements(want, got); diff != "" {
		t.Errorf("rack r1 still runs a pod of the deleted sibling and must stay held (-want,+got):\n%s", diff)
	}
}

// Invariant I3, the other side: once the last pod of the deleted sibling leaves the cache,
// its domain is free again.
func TestChildPlacementInvariant_DeletedSiblingFreesDomainWithLastPod(t *testing.T) {
	c, tCtx := newChildPlacementCache(t, true)
	parent := compositeWithConstraints("parent", "", childrenConstraint("rack", 1))
	old := childPodGroup("pg-old", "parent")
	replacement := childPodGroup("pg-new", "parent")

	c.addComposite(parent)
	c.addPodGroup(old)
	c.addPodGroup(replacement)
	pod := c.bindPod("old-0", old.Name, "n1")
	c.removePodGroup(old)
	if err := c.cache.RemovePod(c.logger, pod); err != nil {
		t.Fatal(err)
	}

	got, status := c.generate(tCtx, makePodGroupInfoFromPG(replacement))
	if !status.IsSuccess() {
		t.Fatalf("unexpected status: %v", status.AsError())
	}
	want := map[string][]string{"r1": {"n1"}, "r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}}
	if diff := diffPlacements(want, got); diff != "" {
		t.Errorf("unexpected placements (-want,+got):\n%s", diff)
	}
}

// Invariant I4: a child that already has pods in a domain can always place more pods there.
// Adding pods to a child that is already counted in a domain does not change that domain's
// count, so it can't create a violation. This matters after the gate was off for a while
// (children may share a rack), and for replacement pods of a running child.
func TestChildPlacementInvariant_PinnedChildKeepsItsDomainWhenOverfull(t *testing.T) {
	c, tCtx := newChildPlacementCache(t, true)
	parent := compositeWithConstraints("parent", "", childrenConstraint("rack", 1))
	pg1 := childPodGroup("pg1", "parent")
	pg2 := childPodGroup("pg2", "parent")

	c.addComposite(parent)
	c.addPodGroup(pg1)
	c.addPodGroup(pg2)
	// Placed while the gate was off: both children share r1.
	c.bindPod("pg1-0", pg1.Name, "n1")
	c.bindPod("pg2-0", pg2.Name, "n1")

	got, status := c.generate(tCtx, makePodGroupInfoFromPG(pg2))
	if !status.IsSuccess() {
		t.Fatalf("pg2 is pinned to r1 by its running pod and must still get a placement there, got status: %v", status.AsError())
	}
	want := map[string][]string{"r1": {"n1"}}
	if diff := diffPlacements(want, got); diff != "" {
		t.Errorf("unexpected placements (-want,+got):\n%s", diff)
	}
}

// Invariant I2: a sibling's assumed pods hold their domain, and forgetting them
// (binding failure, rejected gang) frees it in the next snapshot.
func TestChildPlacementInvariant_ForgottenAssumedSiblingFreesDomain(t *testing.T) {
	c, tCtx := newChildPlacementCache(t, true)
	parent := compositeWithConstraints("parent", "", childrenConstraint("rack", 1))
	pg1 := childPodGroup("pg1", "parent")
	pg2 := childPodGroup("pg2", "parent")
	c.addComposite(parent)
	c.addPodGroup(pg1)
	c.addPodGroup(pg2)

	pod := st.MakePod().Name("pg1-0").UID("pg1-0").Namespace(testNamespace).PodGroupName(pg1.Name).Obj()
	c.cache.AddPodGroupMember(pod)
	assumed := pod.DeepCopy()
	assumed.Spec.NodeName = "n2"
	if err := c.cache.AssumePod(c.logger, assumed); err != nil {
		t.Fatal(err)
	}

	got, status := c.generate(tCtx, makePodGroupInfoFromPG(pg2))
	if !status.IsSuccess() {
		t.Fatalf("unexpected status: %v", status.AsError())
	}
	if diff := diffPlacements(map[string][]string{"r1": {"n1"}, "r3": {"n3"}, "r4": {"n4"}}, got); diff != "" {
		t.Errorf("assumed sibling must hold r2 (-want,+got):\n%s", diff)
	}

	if err := c.cache.ForgetPod(c.logger, assumed); err != nil {
		t.Fatal(err)
	}
	got, status = c.generate(tCtx, makePodGroupInfoFromPG(pg2))
	if !status.IsSuccess() {
		t.Fatalf("unexpected status: %v", status.AsError())
	}
	if diff := diffPlacements(map[string][]string{"r1": {"n1"}, "r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}}, got); diff != "" {
		t.Errorf("forgotten assumed pod must free r2 (-want,+got):\n%s", diff)
	}
}

// Invariant I1: only siblings under the same parent count. A group with the same name under
// another parent, or a group in another tree, never holds a domain.
func TestChildPlacementInvariant_OnlySiblingsOfTheSameParentCount(t *testing.T) {
	c, tCtx := newChildPlacementCache(t, true)
	c.addComposite(compositeWithConstraints("parent-a", "", childrenConstraint("rack", 1)))
	c.addComposite(compositeWithConstraints("parent-b", "", childrenConstraint("rack", 1)))
	a1 := childPodGroup("a1", "parent-a")
	b1 := childPodGroup("b1", "parent-b")
	c.addPodGroup(a1)
	c.addPodGroup(b1)
	c.addPodGroup(childPodGroup("standalone", "parent-b"))
	c.bindPod("b1-0", b1.Name, "n1")

	got, status := c.generate(tCtx, makePodGroupInfoFromPG(a1))
	if !status.IsSuccess() {
		t.Fatalf("unexpected status: %v", status.AsError())
	}
	if diff := diffPlacements(map[string][]string{"r1": {"n1"}, "r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}}, got); diff != "" {
		t.Errorf("a pod of another tree must not hold a domain (-want,+got):\n%s", diff)
	}
}

// Invariant I5: a pod group that has pods and no object the scheduler has seen counts
// against the child limit of every parent in its namespace. Its parent is not known, so
// leaving it out could put two children of one parent in a domain. The count is a bound from
// above: a child limit is never exceeded because of it, and a domain can stay closed to
// parents the group never belonged to.
func TestChildPlacementInvariant_UnobservedGroupCountsUnderEveryParent(t *testing.T) {
	c, tCtx := newChildPlacementCache(t, true)
	c.addComposite(compositeWithConstraints("p1", "", childrenConstraint("rack", 1)))
	c.addComposite(compositeWithConstraints("p2", "", childrenConstraint("rack", 1)))
	c.addComposite(compositeWithConstraints("unlimited", ""))
	a := childPodGroup("a", "p1")
	b := childPodGroup("b", "p2")
	free := childPodGroup("free", "unlimited", selfConstraint("rack"))
	c.addPodGroup(a)
	c.addPodGroup(b)
	c.addPodGroup(free)
	// The pod is all the scheduler has of the group it names.
	c.bindPod("gone-0", "gone", "n1")

	withoutR1 := map[string][]string{"r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}}
	all := map[string][]string{"r1": {"n1"}, "r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}}
	for name, tt := range map[string]struct {
		target *schedulingv1beta1.PodGroup
		want   map[string][]string
	}{
		"child of p1":                     {target: a, want: withoutR1},
		"child of p2":                     {target: b, want: withoutR1},
		"child of a parent without limit": {target: free, want: all},
	} {
		got, status := c.generate(tCtx, makePodGroupInfoFromPG(tt.target))
		if !status.IsSuccess() {
			t.Fatalf("%s: unexpected status: %v", name, status.AsError())
		}
		if diff := diffPlacements(tt.want, got); diff != "" {
			t.Errorf("%s: unexpected placements (-want,+got):\n%s", name, diff)
		}
	}
}

// Invariant I6: an unobserved pod group stops counting against the parents it is not a child
// of when its object is seen again, and against every parent when its last pod is gone.
// Until then a group that needs the domain waits.
func TestChildPlacementInvariant_UnobservedGroupStopsCounting(t *testing.T) {
	withoutR1 := map[string][]string{"r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}}
	all := map[string][]string{"r1": {"n1"}, "r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}}
	tests := map[string]struct {
		// recover is what happens to the unobserved group "gone", which has pod on n1.
		recover        func(c *childPlacementCache, pod *v1.Pod)
		wantP1, wantP2 map[string][]string
	}{
		"nothing happens: the rack stays closed to both parents": {
			recover: func(*childPlacementCache, *v1.Pod) {},
			wantP1:  withoutR1,
			wantP2:  withoutR1,
		},
		"its last pod is deleted": {
			recover: func(c *childPlacementCache, pod *v1.Pod) {
				if err := c.cache.RemovePod(c.logger, pod); err != nil {
					c.t.Fatal(err)
				}
			},
			wantP1: all,
			wantP2: all,
		},
		"its object is seen as a child of p1": {
			recover: func(c *childPlacementCache, _ *v1.Pod) { c.addPodGroup(childPodGroup("gone", "p1")) },
			wantP1:  withoutR1,
			wantP2:  all,
		},
		"its object is seen without a parent": {
			recover: func(c *childPlacementCache, _ *v1.Pod) { c.addPodGroup(rootPodGroup("gone", "")) },
			wantP1:  all,
			wantP2:  all,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			c, tCtx := newChildPlacementCache(t, true)
			c.addComposite(compositeWithConstraints("p1", "", childrenConstraint("rack", 1)))
			c.addComposite(compositeWithConstraints("p2", "", childrenConstraint("rack", 1)))
			a := childPodGroup("a", "p1")
			b := childPodGroup("b", "p2")
			c.addPodGroup(a)
			c.addPodGroup(b)
			pod := c.bindPod("gone-0", "gone", "n1")
			tt.recover(c, pod)

			for target, want := range map[*schedulingv1beta1.PodGroup]map[string][]string{a: tt.wantP1, b: tt.wantP2} {
				got, status := c.generate(tCtx, makePodGroupInfoFromPG(target))
				if !status.IsSuccess() {
					t.Fatalf("%s: unexpected status: %v", target.Name, status.AsError())
				}
				if diff := diffPlacements(want, got); diff != "" {
					t.Errorf("%s: unexpected placements (-want,+got):\n%s", target.Name, diff)
				}
			}
		})
	}
}

// Invariant I7: unobserved pod groups in every domain leave a child with no placement.
// The group is rejected and not placed over the limit.
func TestChildPlacementInvariant_UnobservedGroupsInEveryDomain(t *testing.T) {
	c, tCtx := newChildPlacementCache(t, true)
	c.addComposite(compositeWithConstraints("p1", "", childrenConstraint("rack", 1)))
	a := childPodGroup("a", "p1")
	c.addPodGroup(a)
	for i, node := range []string{"n1", "n2", "n3", "n4"} {
		name := "gone-" + string(rune('a'+i))
		c.bindPod(name+"-0", name, node)
	}
	got, status := c.generate(tCtx, makePodGroupInfoFromPG(a))
	if !status.IsSuccess() {
		t.Fatalf("unexpected status: %v", status.AsError())
	}
	if len(got) != 0 {
		t.Errorf("expected no placement, got %v", got)
	}
}
