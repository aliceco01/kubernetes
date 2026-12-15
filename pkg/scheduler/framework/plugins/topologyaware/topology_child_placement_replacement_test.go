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
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

// TestGeneratePlacementsDuringReplacement builds the scheduler cache from events, takes a snapshot
// and generates placements, for groups whose predecessor was deleted while its pod still runs.
func TestGeneratePlacementsDuringReplacement(t *testing.T) {
	metrics.Register()
	groupPod := func(name, group, node string) *v1.Pod {
		return st.MakePod().Name(name).UID(name).Namespace(testNamespace).Node(node).PodGroupName(group).Obj()
	}
	root := compositeWithConstraints("root", "", childrenConstraint("rack", 1))
	mid := compositeWithConstraints("mid", "root")
	oldLeaf := childPodGroup("leaf-old", "mid")
	newLeaf := childPodGroup("leaf-new", "mid")
	oldChild := childPodGroup("pg-old", "root")
	newChild := childPodGroup("pg-new", "root")
	terminatingChild := oldChild.DeepCopy()
	terminatingChild.DeletionTimestamp = &metav1.Time{}
	terminatingChild.Finalizers = []string{"scheduling.k8s.io/podgroup-protection"}
	// limited keeps at most one group selected by app=x, itself included, in a rack.
	limited := rootPodGroup("limited", "", peersConstraintFor("rack", 1, "x"))
	rackOfPeerOpen := map[string][]string{"r1": {"n1"}, "r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}}
	rackOfPeerHeld := map[string][]string{"r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}}

	tests := map[string]struct {
		events             func(t *testing.T, logger klog.Logger, c cache.Cache)
		target             fwk.PodGroupInfo
		wantPlacementNodes map[string][]string
	}{
		"composite child keeps the rack of its deleted leaf while the leaf's pod runs": {
			events: func(t *testing.T, logger klog.Logger, c cache.Cache) {
				c.AddGenericPodGroup(fwk.NewGenericCompositePodGroup(root))
				c.AddGenericPodGroup(fwk.NewGenericCompositePodGroup(mid))
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(oldLeaf))
				if err := c.AddPod(logger, groupPod("leaf-old-0", "leaf-old", "n1")); err != nil {
					t.Fatal(err)
				}
				c.RemoveGenericPodGroup(logger, fwk.NewGenericPodGroup(oldLeaf))
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(newLeaf))
			},
			target:             makePodGroupInfoFromCPG(mid),
			wantPlacementNodes: map[string][]string{"r1": {"n1"}},
		},
		"sibling of a deleted child skips its rack while the child's pod runs": {
			events: func(t *testing.T, logger klog.Logger, c cache.Cache) {
				c.AddGenericPodGroup(fwk.NewGenericCompositePodGroup(root))
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(oldChild))
				if err := c.AddPod(logger, groupPod("pg-old-0", "pg-old", "n1")); err != nil {
					t.Fatal(err)
				}
				c.RemoveGenericPodGroup(logger, fwk.NewGenericPodGroup(oldChild))
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(newChild))
			},
			target:             makePodGroupInfoFromPG(newChild),
			wantPlacementNodes: map[string][]string{"r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}},
		},
		// A scheduler that starts after the deletion was requested lists the objects that still exist.
		// The protection finalizer keeps a PodGroup until its last non-terminal pod is gone.
		"cache built after a restart: terminating child kept by its finalizer still holds its rack": {
			events: func(t *testing.T, logger klog.Logger, c cache.Cache) {
				c.AddGenericPodGroup(fwk.NewGenericCompositePodGroup(root))
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(terminatingChild))
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(newChild))
				if err := c.AddPod(logger, groupPod("pg-old-0", "pg-old", "n1")); err != nil {
					t.Fatal(err)
				}
			},
			target:             makePodGroupInfoFromPG(newChild),
			wantPlacementNodes: map[string][]string{"r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}},
		},
		// Without the finalizer the object can be gone before the scheduler starts. The pod still names
		// its group, but nothing links the group to a parent, so it counts against every parent in the namespace.
		"cache built after a restart: child object already gone, its pod still holds the rack": {
			events: func(t *testing.T, logger klog.Logger, c cache.Cache) {
				c.AddGenericPodGroup(fwk.NewGenericCompositePodGroup(root))
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(newChild))
				if err := c.AddPod(logger, groupPod("pg-old-0", "pg-old", "n1")); err != nil {
					t.Fatal(err)
				}
			},
			target:             makePodGroupInfoFromPG(newChild),
			wantPlacementNodes: map[string][]string{"r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}},
		},
		"cache built after a restart: pod listed before its group is not counted twice": {
			events: func(t *testing.T, logger klog.Logger, c cache.Cache) {
				if err := c.AddPod(logger, groupPod("pg-old-0", "pg-old", "n1")); err != nil {
					t.Fatal(err)
				}
				c.AddGenericPodGroup(fwk.NewGenericCompositePodGroup(compositeWithConstraints("root", "", childrenConstraint("rack", 2))))
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(oldChild))
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(newChild))
			},
			target:             makePodGroupInfoFromPG(newChild),
			wantPlacementNodes: map[string][]string{"r1": {"n1"}, "r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}},
		},
		"group without a parent deleted while the scheduler runs holds no rack": {
			events: func(t *testing.T, logger klog.Logger, c cache.Cache) {
				standalone := st.MakePodGroup().Name("standalone").Namespace(testNamespace).Obj()
				c.AddGenericPodGroup(fwk.NewGenericCompositePodGroup(root))
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(newChild))
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(standalone))
				if err := c.AddPod(logger, groupPod("standalone-0", "standalone", "n1")); err != nil {
					t.Fatal(err)
				}
				c.RemoveGenericPodGroup(logger, fwk.NewGenericPodGroup(standalone))
			},
			target:             makePodGroupInfoFromPG(newChild),
			wantPlacementNodes: map[string][]string{"r1": {"n1"}, "r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}},
		},
		"unobserved group in another namespace holds no rack": {
			events: func(t *testing.T, logger klog.Logger, c cache.Cache) {
				c.AddGenericPodGroup(fwk.NewGenericCompositePodGroup(root))
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(newChild))
				other := st.MakePod().Name("other-0").UID("other-0").Namespace("other").Node("n1").PodGroupName("pg-old").Obj()
				if err := c.AddPod(logger, other); err != nil {
					t.Fatal(err)
				}
			},
			target:             makePodGroupInfoFromPG(newChild),
			wantPlacementNodes: map[string][]string{"r1": {"n1"}, "r2": {"n2"}, "r3": {"n3"}, "r4": {"n4"}},
		},
		"peer limit: selected group deleted while its pod runs holds its rack": {
			events: func(t *testing.T, logger klog.Logger, c cache.Cache) {
				peer := rootPodGroup("peer", "x")
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(limited))
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(peer))
				if err := c.AddPod(logger, groupPod("peer-0", "peer", "n1")); err != nil {
					t.Fatal(err)
				}
				c.RemoveGenericPodGroup(logger, fwk.NewGenericPodGroup(peer))
			},
			target:             makePodGroupInfoFromPG(limited),
			wantPlacementNodes: rackOfPeerHeld,
		},
		"peer limit: deleted group frees its rack with its last pod": {
			events: func(t *testing.T, logger klog.Logger, c cache.Cache) {
				peer := rootPodGroup("peer", "x")
				pod := groupPod("peer-0", "peer", "n1")
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(limited))
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(peer))
				if err := c.AddPod(logger, pod); err != nil {
					t.Fatal(err)
				}
				c.RemoveGenericPodGroup(logger, fwk.NewGenericPodGroup(peer))
				if err := c.RemovePod(logger, pod); err != nil {
					t.Fatal(err)
				}
			},
			target:             makePodGroupInfoFromPG(limited),
			wantPlacementNodes: rackOfPeerOpen,
		},
		"peer limit: group whose object was never observed holds its rack": {
			events: func(t *testing.T, logger klog.Logger, c cache.Cache) {
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(limited))
				if err := c.AddPod(logger, groupPod("peer-0", "peer", "n1")); err != nil {
					t.Fatal(err)
				}
			},
			target:             makePodGroupInfoFromPG(limited),
			wantPlacementNodes: rackOfPeerHeld,
		},
		// The labels are gone with the object, so the group counts for every selector until its pods are gone.
		"peer limit: deleted group whose labels did not match holds its rack": {
			events: func(t *testing.T, logger klog.Logger, c cache.Cache) {
				other := rootPodGroup("other", "y")
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(limited))
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(other))
				if err := c.AddPod(logger, groupPod("other-0", "other", "n1")); err != nil {
					t.Fatal(err)
				}
				c.RemoveGenericPodGroup(logger, fwk.NewGenericPodGroup(other))
			},
			target:             makePodGroupInfoFromPG(limited),
			wantPlacementNodes: rackOfPeerHeld,
		},
		"peer limit: the same group with its object and other labels holds no rack": {
			events: func(t *testing.T, logger klog.Logger, c cache.Cache) {
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(limited))
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(rootPodGroup("other", "y")))
				if err := c.AddPod(logger, groupPod("other-0", "other", "n1")); err != nil {
					t.Fatal(err)
				}
			},
			target:             makePodGroupInfoFromPG(limited),
			wantPlacementNodes: rackOfPeerOpen,
		},
		"peer limit: group without an object in another namespace holds no rack": {
			events: func(t *testing.T, logger klog.Logger, c cache.Cache) {
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(limited))
				other := st.MakePod().Name("peer-0").UID("peer-0").Namespace("other").Node("n1").PodGroupName("peer").Obj()
				if err := c.AddPod(logger, other); err != nil {
					t.Fatal(err)
				}
			},
			target:             makePodGroupInfoFromPG(limited),
			wantPlacementNodes: rackOfPeerOpen,
		},
		// The selector can have matched the labels of the missing parent, which select the whole tree.
		"peer limit: group under a parent without an object counts for every selector": {
			events: func(t *testing.T, logger klog.Logger, c cache.Cache) {
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(limited))
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(labeled(childPodGroup("orphan", "never-created"), "y")))
				if err := c.AddPod(logger, groupPod("orphan-0", "orphan", "n1")); err != nil {
					t.Fatal(err)
				}
			},
			target:             makePodGroupInfoFromPG(limited),
			wantPlacementNodes: rackOfPeerHeld,
		},
		// The pod of the deleted leaf is one of the tree's own, so the tree is not counted next to itself.
		"peer limit: tree with a deleted child stays in the rack of the child's pod": {
			events: func(t *testing.T, logger klog.Logger, c cache.Cache) {
				tree := compositeWithConstraints("tree", "", peersConstraintFor("rack", 1, "x"))
				c.AddGenericPodGroup(fwk.NewGenericCompositePodGroup(tree))
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(childPodGroup("leaf-old", "tree")))
				if err := c.AddPod(logger, groupPod("leaf-old-0", "leaf-old", "n1")); err != nil {
					t.Fatal(err)
				}
				c.RemoveGenericPodGroup(logger, fwk.NewGenericPodGroup(childPodGroup("leaf-old", "tree")))
				c.AddGenericPodGroup(fwk.NewGenericPodGroup(childPodGroup("leaf-new", "tree")))
			},
			target:             makePodGroupInfoFromCPG(compositeWithConstraints("tree", "", peersConstraintFor("rack", 1, "x"))),
			wantPlacementNodes: map[string][]string{"r1": {"n1"}},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
				features.GenericWorkload:                 true,
				features.TopologyAwareWorkloadScheduling: true,
				features.CompositePodGroup:               true,
				features.PodGroupTopologyDistribution:    true,
			})
			logger, tCtx := ktesting.NewTestContext(t)

			c := cache.New(tCtx, nil, true, true)
			nodes := childPlacementNodes()
			for _, node := range nodes {
				c.AddNode(logger, node)
			}
			tt.events(t, logger, c)
			snapshot := cache.NewEmptySnapshot()
			if err := c.UpdateSnapshot(logger, snapshot); err != nil {
				t.Fatal(err)
			}

			fh, err := runtime.NewFramework(tCtx, nil, nil, runtime.WithSnapshotSharedLister(snapshot))
			if err != nil {
				t.Fatal(err)
			}
			pl, err := New(tCtx, nil, fh, feature.NewSchedulerFeaturesFromGates(utilfeature.DefaultFeatureGate))
			if err != nil {
				t.Fatal(err)
			}
			placement := &fwk.Placement{Name: initialChildTestPlacement}
			for _, node := range nodes {
				ni := framework.NewNodeInfo()
				ni.SetNode(node)
				placement.Nodes = append(placement.Nodes, ni)
			}

			result, status := pl.GeneratePlacements(tCtx, framework.NewCycleState(), tt.target, placement)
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
			if diff := cmp.Diff(tt.wantPlacementNodes, got); diff != "" {
				t.Errorf("unexpected placements (-want,+got):\n%s", diff)
			}
		})
	}
}
