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
	"strings"
	"testing"

	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/ktesting"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
	"k8s.io/utils/ptr"
)

// unknownTypeConstraint is a constraint of a type that a later release could add.
func unknownTypeConstraint() schedulingv1beta1.PodGroupTopologySpreadConstraint {
	return schedulingv1beta1.PodGroupTopologySpreadConstraint{Type: "Racks", Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1)}
}

func TestUnenforceableConstraint(t *testing.T) {
	one := ptr.To[int32](1)
	selector := &metav1.LabelSelector{}
	tests := map[string]struct {
		constraint                   schedulingv1beta1.PodGroupTopologySpreadConstraint
		onPodGroup, onCompositeGroup bool
	}{
		"ChildGroups": {
			constraint:       schedulingv1beta1.PodGroupTopologySpreadConstraint{Type: schedulingv1beta1.PodGroupTopologySpreadChildGroups, Key: "rack", MaxGroupsPerDomain: one},
			onCompositeGroup: true,
		},
		"PeerGroups": {
			constraint:       schedulingv1beta1.PodGroupTopologySpreadConstraint{Type: schedulingv1beta1.PodGroupTopologySpreadPeerGroups, Key: "rack", MaxGroupsPerDomain: one, GroupSelector: selector},
			onPodGroup:       true,
			onCompositeGroup: true,
		},
		"Pods": {
			constraint: schedulingv1beta1.PodGroupTopologySpreadConstraint{Type: schedulingv1beta1.PodGroupTopologySpreadPods, Key: "rack", MaxPodsPerDomain: one},
			onPodGroup: true,
		},
		"no type": {
			constraint: schedulingv1beta1.PodGroupTopologySpreadConstraint{Key: "rack", MaxGroupsPerDomain: one, MaxPodsPerDomain: one, GroupSelector: selector},
		},
		"unknown type": {
			constraint: schedulingv1beta1.PodGroupTopologySpreadConstraint{Type: "Racks", Key: "rack", MaxGroupsPerDomain: one, MaxPodsPerDomain: one, GroupSelector: selector},
		},
		"ChildGroups without maxGroupsPerDomain": {
			constraint: schedulingv1beta1.PodGroupTopologySpreadConstraint{Type: schedulingv1beta1.PodGroupTopologySpreadChildGroups, Key: "rack", MaxPodsPerDomain: one},
		},
		"PeerGroups without maxGroupsPerDomain": {
			constraint: schedulingv1beta1.PodGroupTopologySpreadConstraint{Type: schedulingv1beta1.PodGroupTopologySpreadPeerGroups, Key: "rack", MaxPodsPerDomain: one, GroupSelector: selector},
		},
		"PeerGroups without a selector": {
			constraint: schedulingv1beta1.PodGroupTopologySpreadConstraint{Type: schedulingv1beta1.PodGroupTopologySpreadPeerGroups, Key: "rack", MaxGroupsPerDomain: one},
		},
		"Pods without maxPodsPerDomain": {
			constraint: schedulingv1beta1.PodGroupTopologySpreadConstraint{Type: schedulingv1beta1.PodGroupTopologySpreadPods, Key: "rack", MaxGroupsPerDomain: one},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			topologySpread := []schedulingv1beta1.PodGroupTopologySpreadConstraint{podsConstraintFor("zone", 1), tt.constraint}
			if got := unenforceableConstraint(topologySpread[1:], podGroupTopologySpreadTypes) == nil; got != tt.onPodGroup {
				t.Errorf("on a PodGroup: expected enforceable=%v, got %v", tt.onPodGroup, got)
			}
			if got := unenforceableConstraint(topologySpread[1:], compositePodGroupTopologySpreadTypes) == nil; got != tt.onCompositeGroup {
				t.Errorf("on a CompositePodGroup: expected enforceable=%v, got %v", tt.onCompositeGroup, got)
			}
			// A constraint that can be enforced does not hide one after it that cannot.
			if got := unenforceableConstraint(topologySpread, podGroupTopologySpreadTypes) == nil; got != tt.onPodGroup {
				t.Errorf("after a Pods constraint: expected enforceable=%v, got %v", tt.onPodGroup, got)
			}
		})
	}
}

// A group is not placed while it, or a group above it, has a constraint the scheduler cannot
// enforce. Placing it would drop a hard limit without telling anyone.
func TestUnenforceableTopologySpreadIsNotPlaced(t *testing.T) {
	unknown := unknownTypeConstraint()
	noLimit := schedulingv1beta1.PodGroupTopologySpreadConstraint{Type: schedulingv1beta1.PodGroupTopologySpreadPods, Key: "rack"}
	tests := map[string]struct {
		target             string
		podGroups          []*schedulingv1beta1.PodGroup
		compositePodGroups []*schedulingv1beta1.CompositePodGroup
		disableGate        bool
		wantCode           fwk.Code
		wantMessage        string
		// wantPreFilterSkip is set when PreFilter has nothing to do for a pod of the target.
		wantPreFilterSkip bool
	}{
		"unknown type on the group": {
			target:      "a",
			podGroups:   []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", unknown)},
			wantCode:    fwk.UnschedulableAndUnresolvable,
			wantMessage: `topology spread constraint of type "Racks" on PodGroup "a" cannot be enforced by this scheduler`,
		},
		"unknown type next to a known one": {
			target:      "a",
			podGroups:   []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", podsConstraintFor("rack", 1), unknown)},
			wantCode:    fwk.UnschedulableAndUnresolvable,
			wantMessage: `type "Racks" on PodGroup "a"`,
		},
		"known type without its limit": {
			target:      "a",
			podGroups:   []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", noLimit)},
			wantCode:    fwk.UnschedulableAndUnresolvable,
			wantMessage: `type "Pods" on PodGroup "a"`,
		},
		"type that a PodGroup does not take": {
			target:      "a",
			podGroups:   []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", childrenConstraint("rack", 1))},
			wantCode:    fwk.UnschedulableAndUnresolvable,
			wantMessage: `type "ChildGroups" on PodGroup "a"`,
		},
		"unknown type on the parent": {
			target:             "a",
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("a", "parent")},
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{compositeWithConstraints("parent", "", unknown)},
			wantCode:           fwk.UnschedulableAndUnresolvable,
			wantMessage:        `type "Racks" on CompositePodGroup "parent"`,
		},
		"unknown type two levels up": {
			target:    "a",
			podGroups: []*schedulingv1beta1.PodGroup{childPodGroup("a", "parent")},
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{
				compositeWithConstraints("root", "", childrenConstraint("block", 2), unknown),
				compositeWithConstraints("parent", "root"),
			},
			wantCode:    fwk.UnschedulableAndUnresolvable,
			wantMessage: `type "Racks" on CompositePodGroup "root"`,
		},
		"unknown type on the CompositePodGroup itself": {
			target:             "parent",
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("a", "parent")},
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{compositeWithConstraints("parent", "", unknown)},
			wantCode:           fwk.UnschedulableAndUnresolvable,
			wantMessage:        `type "Racks" on CompositePodGroup "parent"`,
		},
		"unknown type above parents that name each other": {
			target:    "a",
			podGroups: []*schedulingv1beta1.PodGroup{childPodGroup("a", "x")},
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{
				compositeWithConstraints("x", "y"),
				compositeWithConstraints("y", "x", unknown),
			},
			wantCode:    fwk.UnschedulableAndUnresolvable,
			wantMessage: `type "Racks" on CompositePodGroup "y"`,
		},
		// The parent was replaced by one this scheduler can enforce: the group is placed again.
		"the parent has only known types": {
			target:             "a",
			podGroups:          []*schedulingv1beta1.PodGroup{childPodGroup("a", "parent")},
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{compositeWithConstraints("parent", "", childrenConstraint("rack", 1))},
			wantCode:           fwk.Success,
			wantPreFilterSkip:  true,
		},
		// What a constraint of an unknown type on another group asks of this group is not known.
		"unknown type on a group that is not above this one": {
			target: "a",
			podGroups: []*schedulingv1beta1.PodGroup{
				childPodGroup("a", "parent"),
				rootPodGroup("b", "", unknown),
				childPodGroup("c", "parent", unknown),
			},
			compositePodGroups: []*schedulingv1beta1.CompositePodGroup{
				compositeWithConstraints("parent", ""),
				compositeWithConstraints("other", "", unknown),
			},
			wantCode:          fwk.Success,
			wantPreFilterSkip: true,
		},
		"gate disabled: the list is not read": {
			target:            "a",
			podGroups:         []*schedulingv1beta1.PodGroup{rootPodGroup("a", "", unknown)},
			disableGate:       true,
			wantCode:          fwk.Success,
			wantPreFilterSkip: true,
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
			snapshot := peerTestSnapshot(t, tt.podGroups, tt.compositePodGroups, nil, nil)
			fh, err := runtime.NewFramework(tCtx, nil, nil, runtime.WithSnapshotSharedLister(snapshot))
			if err != nil {
				t.Fatal(err)
			}
			pl, err := New(tCtx, nil, fh, feature.NewSchedulerFeaturesFromGates(utilfeature.DefaultFeatureGate))
			if err != nil {
				t.Fatalf("failed when creating plugin: %v", err)
			}
			check := func(what string, status *fwk.Status) {
				t.Helper()
				if status.Code() != tt.wantCode {
					t.Fatalf("%s: expected %v, got %v: %v", what, tt.wantCode, status.Code(), status.Message())
				}
				if !strings.Contains(status.Message(), tt.wantMessage) {
					t.Errorf("%s: expected a message with %q, got %q", what, tt.wantMessage, status.Message())
				}
			}

			var target fwk.PodGroupInfo
			isPodGroup := false
			if i := slices.IndexFunc(tt.podGroups, func(pg *schedulingv1beta1.PodGroup) bool { return pg.Name == tt.target }); i >= 0 {
				target = makePodGroupInfoFromPG(tt.podGroups[i])
				isPodGroup = true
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
			check("GeneratePlacements", status)
			if status.IsSuccess() && len(result.Placements) == 0 {
				t.Errorf("GeneratePlacements: expected a placement")
			}

			if !isPodGroup {
				return
			}
			pod := st.MakePod().Name("incoming").UID("incoming").Namespace(testNamespace).PodGroupName(tt.target).Obj()
			_, status = pl.PreFilter(tCtx, framework.NewCycleState(), pod, nil)
			if tt.wantPreFilterSkip {
				if !status.IsSkip() {
					t.Fatalf("PreFilter: expected Skip, got %v", status)
				}
				return
			}
			check("PreFilter", status)
		})
	}
}
