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

	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/sets"
	fwk "k8s.io/kube-scheduler/framework"
)

// peerGroup is a PodGroup or CompositePodGroup that can count against a scope: Peers constraint.
type peerGroup struct {
	key      fwk.EntityKey
	labels   labels.Set
	parent   *string
	topology []schedulingv1beta1.TopologyConstraint
}

// peersConstraint returns the scope: Peers constraint among the given ones, if any.
func peersConstraint(topology []schedulingv1beta1.TopologyConstraint) *schedulingv1beta1.TopologyConstraint {
	for i := range topology {
		c := &topology[i]
		if c.Scope != nil && *c.Scope == schedulingv1beta1.TopologyConstraintScopePeers && c.MaxGroupsPerDomain != nil && c.GroupSelector != nil {
			return c
		}
	}
	return nil
}

// peerIndex answers which groups of one namespace are selected by a Peers constraint
// and which domains they have pods in.
type peerIndex struct {
	lister  fwk.SharedLister
	groups  []*peerGroup
	byKey   map[fwk.EntityKey]*peerGroup
	domains map[fwk.EntityKey]map[string]sets.Set[string]
}

func newPeerIndex(lister fwk.SharedLister, namespace string) *peerIndex {
	idx := &peerIndex{
		lister:  lister,
		byKey:   make(map[fwk.EntityKey]*peerGroup),
		domains: make(map[fwk.EntityKey]map[string]sets.Set[string]),
	}
	for _, pg := range lister.PodGroups().List(namespace) {
		g := &peerGroup{key: fwk.PodGroupKey(namespace, pg.Name), labels: pg.Labels, parent: pg.Spec.ParentCompositePodGroupName}
		if pg.Spec.SchedulingConstraints != nil {
			g.topology = pg.Spec.SchedulingConstraints.Topology
		}
		idx.groups = append(idx.groups, g)
		idx.byKey[g.key] = g
	}
	for _, cpg := range lister.CompositePodGroups().List(namespace) {
		g := &peerGroup{key: fwk.CompositePodGroupKey(namespace, cpg.Name), labels: cpg.Labels, parent: cpg.Spec.ParentCompositePodGroupName}
		if cpg.Spec.SchedulingConstraints != nil {
			g.topology = cpg.Spec.SchedulingConstraints.Topology
		}
		idx.groups = append(idx.groups, g)
		idx.byKey[g.key] = g
	}
	return idx
}

// isAncestor reports whether a is an ancestor of b.
func (idx *peerIndex) isAncestor(a, b fwk.EntityKey) bool {
	g := idx.byKey[b]
	for g != nil && g.parent != nil {
		parentKey := fwk.CompositePodGroupKey(b.GetNamespace(), *g.parent)
		if parentKey == a {
			return true
		}
		g = idx.byKey[parentKey]
	}
	return false
}

// sameBranch reports whether the groups are the same group or one is an ancestor of the other.
// Such groups share pods, so they never count against each other.
func (idx *peerIndex) sameBranch(a, b fwk.EntityKey) bool {
	return a == b || idx.isAncestor(a, b) || idx.isAncestor(b, a)
}

// domainsOf returns the domains of the topology key in which the group has scheduled or assumed pods.
func (idx *peerIndex) domainsOf(group fwk.EntityKey, topologyKey string) (sets.Set[string], error) {
	if domains, ok := idx.domains[group][topologyKey]; ok {
		return domains, nil
	}
	states, err := leafPodGroupStates(idx.lister, group)
	if err != nil {
		return nil, err
	}
	domains := sets.New[string]()
	nodeInfos := idx.lister.NodeInfos()
	for _, state := range states {
		for _, pod := range state.ScheduledPods() {
			node, err := nodeInfos.Get(pod.Spec.NodeName)
			if err != nil {
				// A pod on a node outside the snapshot holds no domain the scheduler can place into.
				continue
			}
			if domain := node.Node().Labels[topologyKey]; domain != "" {
				domains.Insert(domain)
			}
		}
	}
	if idx.domains[group] == nil {
		idx.domains[group] = make(map[string]sets.Set[string])
	}
	idx.domains[group][topologyKey] = domains
	return domains, nil
}

// selected returns the groups the selector of owner's Peers constraint selects. A group is
// left out when it shares a branch with owner, or when one of its ancestors is selected too,
// so that one tree counts once.
func (idx *peerIndex) selected(owner fwk.EntityKey, selector labels.Selector) []*peerGroup {
	matches := sets.New[fwk.EntityKey]()
	for _, g := range idx.groups {
		if !idx.sameBranch(owner, g.key) && selector.Matches(g.labels) {
			matches.Insert(g.key)
		}
	}
	var result []*peerGroup
	for _, g := range idx.groups {
		if !matches.Has(g.key) {
			continue
		}
		covered := false
		for ancestor := range matches {
			if idx.isAncestor(ancestor, g.key) {
				covered = true
				break
			}
		}
		if !covered {
			result = append(result, g)
		}
	}
	return result
}

// getPeerConstraints evaluates scope: Peers constraints for the group.
// The first result is the group's own constraint with the number of selected groups in each
// domain, or nil. The second holds, per topology key, the domains the group must stay out of
// because a group that selects it is there and that group's limit is reached.
func (pl *TopologyPlacement) getPeerConstraints(pgi fwk.PodGroupInfo) (*childPlacementConstraint, map[string]sets.Set[string], error) {
	lister := pl.handle.SnapshotSharedLister()
	idx := newPeerIndex(lister, pgi.GetNamespace())
	self := idx.byKey[pgi.GetKey()]
	if self == nil {
		return nil, nil, nil
	}

	var own *childPlacementConstraint
	if c := peersConstraint(self.topology); c != nil {
		selector, err := metav1.LabelSelectorAsSelector(c.GroupSelector)
		if err != nil {
			return nil, nil, fmt.Errorf("parsing groupSelector of %s: %w", self.key, err)
		}
		own = &childPlacementConstraint{
			key:                c.Key,
			maxGroupsPerDomain: int(*c.MaxGroupsPerDomain),
			siblingsPerDomain:  make(map[string]int),
		}
		for _, g := range idx.selected(self.key, selector) {
			domains, err := idx.domainsOf(g.key, c.Key)
			if err != nil {
				return nil, nil, err
			}
			for domain := range domains {
				own.siblingsPerDomain[domain]++
			}
		}
	}

	var blocked map[string]sets.Set[string]
	for _, g := range idx.groups {
		c := peersConstraint(g.topology)
		if c == nil || idx.sameBranch(self.key, g.key) {
			continue
		}
		selector, err := metav1.LabelSelectorAsSelector(c.GroupSelector)
		if err != nil {
			// The constraint of another group is invalid. It is reported when that group is scheduled.
			continue
		}
		if !selector.Matches(self.labels) {
			continue
		}
		held, err := idx.domainsOf(g.key, c.Key)
		if err != nil {
			return nil, nil, err
		}
		if held.Len() == 0 {
			continue
		}
		ownDomains, err := idx.domainsOf(self.key, c.Key)
		if err != nil {
			return nil, nil, err
		}
		var others []*peerGroup
		if *c.MaxGroupsPerDomain > 1 {
			others = idx.selected(g.key, selector)
		}
		for domain := range held {
			if ownDomains.Has(domain) {
				// This group is already counted in the domain.
				continue
			}
			// g itself and this group.
			count := 2
			for _, other := range others {
				if idx.sameBranch(self.key, other.key) {
					continue
				}
				otherDomains, err := idx.domainsOf(other.key, c.Key)
				if err != nil {
					return nil, nil, err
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
	return own, blocked, nil
}
