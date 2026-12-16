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
	"testing"

	v1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/ktesting"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/scheduler/backend/cache"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
)

// BenchmarkGetPeerConstraints measures the peer limit evaluation for one group in a
// namespace of n groups that each have a pod in one of 100 racks.
//
// The cases differ in how many groups have a peer limit and in maxGroupsPerDomain. A limit
// above 1 on another group that selects the scheduled group makes the evaluation list the
// groups that limit selects, which is the part that grows with the square of n.
func BenchmarkGetPeerConstraints(b *testing.B) {
	const racks = 100
	type shape struct {
		name string
		// limited reports whether group i has a peer limit that selects every group.
		limited func(i int) bool
		max     int32
		// depth is the number of CompositePodGroups above each group.
		depth int
		// selectedParents gives the CompositePodGroups the label the limits select.
		selectedParents bool
		// ownSelector gives each limit a selector of its own that selects every group.
		ownSelector bool
		// sharedParents is the number of groups under one CompositePodGroup, 1 if not set.
		sharedParents int
	}
	shapes := []shape{
		{name: "only the scheduled group has a limit", limited: func(i int) bool { return i == 0 }, max: 2},
		{name: "every group has a limit of 1", limited: func(int) bool { return true }, max: 1},
		{name: "every group has a limit of 2", limited: func(int) bool { return true }, max: 2},
		{name: "every group has a limit of 2, under 3 levels", limited: func(int) bool { return true }, max: 2, depth: 3},
		{name: "every group has a limit of 2, under a selected parent", limited: func(int) bool { return true }, max: 2, depth: 1, selectedParents: true},
		{name: "every group has a limit of 2, 10 groups under each selected parent", limited: func(int) bool { return true }, max: 2, depth: 1, selectedParents: true, sharedParents: 10},
		{name: "every group has a limit of 2 with a selector of its own", limited: func(int) bool { return true }, max: 2, ownSelector: true},
	}
	for _, s := range shapes {
		for _, n := range []int{100, 500, 1000, 2000} {
			b.Run(fmt.Sprintf("%s/groups=%d", s.name, n), func(b *testing.B) {
				featuregatetesting.SetFeatureGatesDuringTest(b, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
					features.GenericWorkload:                 true,
					features.TopologyAwareWorkloadScheduling: true,
					features.CompositePodGroup:               true,
					features.PodGroupTopologySpread:          true,
				})
				_, tCtx := ktesting.NewTestContext(b)

				nodes := make([]*v1.Node, racks)
				for i := range nodes {
					nodes[i] = st.MakeNode().Name(fmt.Sprintf("n%d", i)).Label("rack", fmt.Sprintf("r%d", i)).Obj()
				}
				var podGroups []*schedulingv1beta1.PodGroup
				var composites []*schedulingv1beta1.CompositePodGroup
				var pods []*v1.Pod
				for i := range n {
					name := fmt.Sprintf("g%d", i)
					parent := ""
					// Groups that share parents use the chain of the first group of their set.
					owner := i
					if s.sharedParents > 1 {
						owner = i - i%s.sharedParents
					}
					for level := range s.depth {
						cpgName := fmt.Sprintf("c%d-%d", owner, level)
						if owner == i {
							cpg := compositeWithConstraints(cpgName, parent)
							if s.selectedParents {
								cpg = labeled(cpg, "x")
							}
							composites = append(composites, cpg)
						}
						parent = cpgName
					}
					var constraints []any
					if s.limited(i) {
						c := peersConstraintFor("rack", s.max, "x")
						if s.ownSelector {
							c.GroupSelector = &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{
								{Key: "app", Operator: metav1.LabelSelectorOpIn, Values: []string{"x", name}},
							}}
						}
						constraints = append(constraints, c)
					}
					var pg *schedulingv1beta1.PodGroup
					if parent == "" {
						pg = rootPodGroup(name, "x", constraints...)
					} else {
						pg = labeled(childPodGroup(name, parent, constraints...), "x")
					}
					podGroups = append(podGroups, pg)
					if i > 0 {
						pods = append(pods, st.MakePod().Name(name).UID(name).Namespace(testNamespace).Node(nodes[i%racks].Name).PodGroupName(name).Obj())
					}
				}
				snapshot := cache.NewTestSnapshotWithPodGroups(pods, nodes, podGroups, composites)
				if snapshot == nil {
					b.Fatal("failed to build snapshot")
				}
				fh, err := runtime.NewFramework(tCtx, nil, nil, runtime.WithSnapshotSharedLister(snapshot))
				if err != nil {
					b.Fatal(err)
				}
				pl, err := New(tCtx, nil, fh, feature.NewSchedulerFeaturesFromGates(utilfeature.DefaultFeatureGate))
				if err != nil {
					b.Fatal(err)
				}
				target := makePodGroupInfoFromPG(podGroups[0])

				b.ResetTimer()
				for b.Loop() {
					if _, _, err := pl.getPeerConstraints(target); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
