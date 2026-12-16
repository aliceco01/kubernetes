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
	"math/rand"
	"testing"

	"github.com/google/go-cmp/cmp"
	v1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/ktesting"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/scheduler/backend/cache"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
	"k8s.io/utils/ptr"
)

// blockedByListing computes the second result of getPeerConstraints by listing, for every
// group with a peer limit, the groups that limit selects.
func blockedByListing(pl *TopologyPlacement, pgi fwk.PodGroupInfo) (map[string]sets.Set[string], error) {
	idx := newPeerIndex(pl.handle.SnapshotSharedLister(), pgi.GetNamespace())
	self := idx.byKey[pgi.GetKey()]
	if self == nil || !idx.hasPeerLimit {
		return nil, nil
	}
	idx.addObjectless(pgi.GetNamespace())
	var blocked map[string]sets.Set[string]
	for _, g := range idx.groups {
		c := peersConstraint(g.topologySpread)
		if c == nil || idx.sameBranch(self.key, g.key) {
			continue
		}
		selector, err := metav1.LabelSelectorAsSelector(c.GroupSelector)
		if err != nil || !idx.matches(selector, self) {
			continue
		}
		held, err := idx.domainsOf(g.key, c.Key)
		if err != nil {
			return nil, err
		}
		ownDomains, err := idx.domainsOf(self.key, c.Key)
		if err != nil {
			return nil, err
		}
		for domain := range held {
			if ownDomains.Has(domain) {
				continue
			}
			count := 2
			for _, other := range idx.selected(g.key, selector) {
				if idx.sameBranch(self.key, other.key) {
					continue
				}
				otherDomains, err := idx.domainsOf(other.key, c.Key)
				if err != nil {
					return nil, err
				}
				if otherDomains.Has(domain) {
					count++
				}
			}
			if count > int(*c.MaxGroupsPerDomain) {
				if blocked == nil {
					blocked = make(map[string]sets.Set[string])
				}
				if blocked[c.Key] == nil {
					blocked[c.Key] = sets.New[string]()
				}
				blocked[c.Key].Insert(domain)
			}
		}
	}
	return blocked, nil
}

// TestPeerLimitCountsMatchListing compares the domains getPeerConstraints blocks with the
// result of listing the selected groups per limit, on random trees of groups.
func TestPeerLimitCountsMatchListing(t *testing.T) {
	featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
		features.GenericWorkload:                 true,
		features.TopologyAwareWorkloadScheduling: true,
		features.CompositePodGroup:               true,
		features.PodGroupTopologySpread:          true,
	})
	_, tCtx := ktesting.NewTestContext(t)

	var nodes []*v1.Node
	for i := range 8 {
		nodes = append(nodes, st.MakeNode().Name(fmt.Sprintf("n%d", i)).Label("rack", fmt.Sprintf("r%d", i%4)).Label("block", fmt.Sprintf("b%d", i%2)).Obj())
	}
	nodes = append(nodes, st.MakeNode().Name("unlabeled").Obj())

	selectors := []*metav1.LabelSelector{
		{MatchLabels: map[string]string{"app": "a"}},
		{MatchLabels: map[string]string{"app": "b"}},
		{},
		{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: metav1.LabelSelectorOpIn, Values: []string{"a", "b"}}}},
		{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: metav1.LabelSelectorOpDoesNotExist}}},
	}
	apps := []string{"a", "a", "b", ""}

	var compared, withBlocked, aboveOne, cyclic, selectedAncestor int
	for _, withCycles := range []bool{false, true} {
		rng := rand.New(rand.NewSource(6545))
		for round := range 1500 {
			limit := func() []any {
				if rng.Intn(10) < 4 {
					return nil
				}
				return []any{schedulingv1beta1.PodGroupTopologySpreadConstraint{
					Type:               schedulingv1beta1.PodGroupTopologySpreadPeerGroups,
					Key:                []string{"rack", "rack", "block"}[rng.Intn(3)],
					MaxGroupsPerDomain: ptr.To(int32(1 + rng.Intn(4))),
					GroupSelector:      selectors[rng.Intn(len(selectors))],
				}}
			}
			numComposites := rng.Intn(8)
			parent := func(self int) string {
				switch r := rng.Intn(10); {
				case numComposites == 0 || r < 3:
					return ""
				case r == 3:
					return "missing"
				}
				if withCycles {
					return fmt.Sprintf("c%d", rng.Intn(numComposites))
				}
				// A parent with a lower number, so that there is no cycle.
				if self == 0 {
					return ""
				}
				return fmt.Sprintf("c%d", rng.Intn(min(self, numComposites)))
			}
			var composites []*schedulingv1beta1.CompositePodGroup
			for i := range numComposites {
				cpg := compositeWithConstraints(fmt.Sprintf("c%d", i), parent(i), limit()...)
				if app := apps[rng.Intn(len(apps))]; app != "" {
					cpg = labeled(cpg, app)
				}
				composites = append(composites, cpg)
			}
			var podGroups []*schedulingv1beta1.PodGroup
			var pods []*v1.Pod
			addPods := func(group string) {
				for i := range rng.Intn(3) {
					name := fmt.Sprintf("%s-%d", group, i)
					pods = append(pods, st.MakePod().Name(name).UID(name).Namespace(testNamespace).Node(nodes[rng.Intn(len(nodes))].Name).PodGroupName(group).Obj())
				}
			}
			for i := range 1 + rng.Intn(14) {
				name := fmt.Sprintf("g%d", i)
				var pg *schedulingv1beta1.PodGroup
				if p := parent(numComposites); p == "" {
					pg = rootPodGroup(name, "", limit()...)
				} else {
					pg = childPodGroup(name, p, limit()...)
				}
				if app := apps[rng.Intn(len(apps))]; app != "" {
					pg = labeled(pg, app)
				}
				podGroups = append(podGroups, pg)
				addPods(name)
			}
			// Pods of a group without an object.
			if rng.Intn(4) == 0 {
				addPods("gone")
				pods = append(pods, st.MakePod().Name("gone-x").UID("gone-x").Namespace(testNamespace).Node(nodes[0].Name).PodGroupName("gone").Obj())
			}

			snapshot := cache.NewTestSnapshotWithPodGroups(pods, nodes, podGroups, composites)
			if snapshot == nil {
				t.Fatalf("round %d: failed to build snapshot", round)
			}
			fh, err := runtime.NewFramework(tCtx, nil, nil, runtime.WithSnapshotSharedLister(snapshot))
			if err != nil {
				t.Fatal(err)
			}
			pl, err := New(tCtx, nil, fh, feature.NewSchedulerFeaturesFromGates(utilfeature.DefaultFeatureGate))
			if err != nil {
				t.Fatal(err)
			}

			idx := newPeerIndex(snapshot, testNamespace)
			idx.addObjectless(testNamespace)
			if idx.hasCycle() {
				cyclic++
			}
			for _, g := range idx.groups {
				c := peersConstraint(g.topologySpread)
				if c == nil || *c.MaxGroupsPerDomain == 1 {
					continue
				}
				aboveOne++
				selector, _ := metav1.LabelSelectorAsSelector(c.GroupSelector)
				idx.walkAncestors(g.key, func(ancestor fwk.EntityKey, known bool) bool {
					if known && idx.matches(selector, idx.byKey[ancestor]) {
						selectedAncestor++
						return false
					}
					return true
				})
			}

			var targets []fwk.PodGroupInfo
			for _, pg := range podGroups {
				targets = append(targets, makePodGroupInfoFromPG(pg))
			}
			for _, cpg := range composites {
				targets = append(targets, makePodGroupInfoFromCPG(cpg))
			}
			for _, target := range targets {
				_, got, gotErr := pl.getPeerConstraints(target)
				want, wantErr := blockedByListing(pl, target)
				if (gotErr != nil) != (wantErr != nil) {
					t.Fatalf("round %d, cycles %v, %s: error %v, by listing %v", round, withCycles, target.GetKey(), gotErr, wantErr)
				}
				if diff := cmp.Diff(want, got); diff != "" {
					t.Fatalf("round %d, cycles %v, %s: blocked domains differ from listing (-want,+got):\n%s", round, withCycles, target.GetKey(), diff)
				}
				compared++
				if len(got) > 0 {
					withBlocked++
				}
			}
		}
	}
	t.Logf("compared %d groups, %d with blocked domains, %d limits above 1 of which %d on a group with a selected ancestor, %d namespaces with a cycle", compared, withBlocked, aboveOne, selectedAncestor, cyclic)
	if withBlocked == 0 || selectedAncestor == 0 || cyclic == 0 {
		t.Errorf("the random trees do not cover blocked domains, selected ancestors and cycles")
	}
}
