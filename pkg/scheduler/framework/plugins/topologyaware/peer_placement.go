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

	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/sets"
	fwk "k8s.io/kube-scheduler/framework"
)

// peerGroup is a PodGroup or CompositePodGroup that can count against a peer limit.
type peerGroup struct {
	key            fwk.EntityKey
	labels         labels.Set
	parent         *fwk.EntityKey
	topologySpread []schedulingv1beta1.PodGroupTopologySpreadConstraint
	// objectless is set for a group that has state in the snapshot and no API object:
	// it was deleted while its pods run, or the scheduler has not seen its object.
	// Its labels are not known, so it counts for every selector.
	objectless bool
}

// peersConstraint returns the peer limit among the given ones, if any.
func peersConstraint(topologySpread []schedulingv1beta1.PodGroupTopologySpreadConstraint) *schedulingv1beta1.PodGroupTopologySpreadConstraint {
	for i := range topologySpread {
		c := &topologySpread[i]
		if c.Type == schedulingv1beta1.PodGroupTopologySpreadPeerGroups && c.MaxGroupsPerDomain != nil {
			return c
		}
	}
	return nil
}

// peerIndex answers which groups of one namespace are selected by a peer limit
// and which domains they have pods in.
type peerIndex struct {
	lister  fwk.SharedLister
	groups  []*peerGroup
	byKey   map[fwk.EntityKey]*peerGroup
	domains map[fwk.EntityKey]map[string]sets.Set[string]
	// hasPeerLimit reports whether any group of the namespace has a peer limit.
	hasPeerLimit bool
	// classes holds what was computed for the peer limits seen so far, by selector and topology key.
	classes map[string]*peerClass
	// cyclic is set once the parents of the namespace were checked for a cycle.
	cyclic *bool
}

// peerClass holds what the peer limits with one selector and one topology key have in common.
// Groups of one workload usually carry the same peer limit, so the selected groups and their
// count per domain are computed once for all of them.
type peerClass struct {
	topologyKey string
	// matched holds the groups the selector selects.
	matched sets.Set[fwk.EntityKey]
	// total is the number of selected groups per domain, where a selected group with a
	// selected ancestor is left out, so that one tree counts once.
	total map[string]int
	// below is the same count for the groups below a group, where a selected group is left
	// out if another selected group is between it and the group.
	below map[fwk.EntityKey]map[string]int
}

// class returns the groups the selector selects and how many of them hold each domain of the
// topology key. It must not be used when the parents of the namespace have a cycle.
func (idx *peerIndex) class(selector labels.Selector, topologyKey string) (*peerClass, error) {
	id := topologyKey + "\x00" + selector.String()
	if c, ok := idx.classes[id]; ok {
		return c, nil
	}
	c := &peerClass{
		topologyKey: topologyKey,
		matched:     sets.New[fwk.EntityKey](),
		total:       make(map[string]int),
		below:       make(map[fwk.EntityKey]map[string]int),
	}
	for _, g := range idx.groups {
		if idx.matches(selector, g) {
			c.matched.Insert(g.key)
		}
	}
	for _, g := range idx.groups {
		if !c.matched.Has(g.key) {
			continue
		}
		domains, err := idx.domainsOf(g.key, topologyKey)
		if err != nil {
			return nil, err
		}
		if domains.Len() == 0 {
			continue
		}
		// The group counts below each ancestor up to the nearest selected one. If there is
		// none, it counts for the namespace.
		covered := false
		idx.walkAncestors(g.key, func(ancestor fwk.EntityKey, _ bool) bool {
			counts := c.below[ancestor]
			if counts == nil {
				counts = make(map[string]int, domains.Len())
				c.below[ancestor] = counts
			}
			for domain := range domains {
				counts[domain]++
			}
			covered = c.matched.Has(ancestor)
			return !covered
		})
		if !covered {
			for domain := range domains {
				c.total[domain]++
			}
		}
	}
	if idx.classes == nil {
		idx.classes = make(map[string]*peerClass)
	}
	idx.classes[id] = c
	return c, nil
}

// at returns how many selected groups hold the domain in the tree of the group, the group
// included, where one tree counts once.
func (c *peerClass) at(idx *peerIndex, group fwk.EntityKey, domain string) (int, error) {
	if !c.matched.Has(group) {
		return c.below[group][domain], nil
	}
	domains, err := idx.domainsOf(group, c.topologyKey)
	if err != nil || !domains.Has(domain) {
		return 0, err
	}
	return 1, nil
}

// others returns how many groups the class selects for a peer limit of owner in the domain,
// without the groups above self. The domain must not be one self has pods in. It gives what selected gives for owner,
// counted in the domain: the selected groups outside the branch of owner, where a group
// counts if no selected group outside that branch is above it.
func (c *peerClass) others(idx *peerIndex, owner, self fwk.EntityKey, domain string) (int, error) {
	count := c.total[domain]
	var ancestors []fwk.EntityKey
	// Walking up from owner, take out the tree of each group on the way and put back
	// what is below its parent. That leaves the groups next to the branch of owner.
	n, err := c.at(idx, owner, domain)
	if err != nil {
		return 0, err
	}
	count -= n
	idx.walkAncestors(owner, func(ancestor fwk.EntityKey, _ bool) bool {
		ancestors = append(ancestors, ancestor)
		count += c.below[ancestor][domain]
		n, err = c.at(idx, ancestor, domain)
		count -= n
		return err == nil
	})
	if err != nil {
		return 0, err
	}
	// Self is counted by the caller. A selected group above self that is not above owner
	// too counts for owner as well, and the highest one stands for its tree. Self and the
	// groups below it have no pods in the domain, because the caller skips the domains of self.
	var top *fwk.EntityKey
	idx.walkAncestors(self, func(ancestor fwk.EntityKey, _ bool) bool {
		if slices.Contains(ancestors, ancestor) {
			return false
		}
		if c.matched.Has(ancestor) {
			top = &ancestor
		}
		return true
	})
	if top == nil {
		return count, nil
	}
	n, err = c.at(idx, *top, domain)
	return count - n, err
}

// hasCycle reports whether the parents of a group of the namespace form a cycle. The API
// does not reject one.
func (idx *peerIndex) hasCycle() bool {
	if idx.cyclic != nil {
		return *idx.cyclic
	}
	cyclic := false
	const onPath, done = 1, 2
	state := make(map[fwk.EntityKey]int8, len(idx.byKey))
	var path []fwk.EntityKey
	for _, g := range idx.groups {
		if state[g.key] != 0 {
			continue
		}
		path = append(path[:0], g.key)
		state[g.key] = onPath
		idx.walkAncestors(g.key, func(ancestor fwk.EntityKey, _ bool) bool {
			switch state[ancestor] {
			case onPath:
				cyclic = true
				return false
			case done:
				return false
			}
			state[ancestor] = onPath
			path = append(path, ancestor)
			return true
		})
		if cyclic {
			break
		}
		for _, key := range path {
			state[key] = done
		}
	}
	idx.cyclic = &cyclic
	return cyclic
}

func newPeerIndex(lister fwk.SharedLister, namespace string) *peerIndex {
	idx := &peerIndex{
		lister:  lister,
		byKey:   make(map[fwk.EntityKey]*peerGroup),
		domains: make(map[fwk.EntityKey]map[string]sets.Set[string]),
	}
	parentKey := func(name *string) *fwk.EntityKey {
		if name == nil {
			return nil
		}
		key := fwk.CompositePodGroupKey(namespace, *name)
		return &key
	}
	for _, pg := range lister.PodGroups().List(namespace) {
		g := &peerGroup{key: fwk.PodGroupKey(namespace, pg.Name), labels: pg.Labels, parent: parentKey(pg.Spec.ParentCompositePodGroupName)}
		if pg.Spec.SchedulingConstraints != nil {
			g.topologySpread = pg.Spec.SchedulingConstraints.TopologySpread
		}
		idx.add(g)
	}
	for _, cpg := range lister.CompositePodGroups().List(namespace) {
		g := &peerGroup{key: fwk.CompositePodGroupKey(namespace, cpg.Name), labels: cpg.Labels, parent: parentKey(cpg.Spec.ParentCompositePodGroupName)}
		if cpg.Spec.SchedulingConstraints != nil {
			g.topologySpread = cpg.Spec.SchedulingConstraints.TopologySpread
		}
		idx.add(g)
	}
	return idx
}

func (idx *peerIndex) add(g *peerGroup) {
	idx.groups = append(idx.groups, g)
	idx.byKey[g.key] = g
	if peersConstraint(g.topologySpread) != nil {
		idx.hasPeerLimit = true
	}
}

// addObjectless adds the groups of the namespace that have pods in the snapshot and no API
// object. Their pods hold their domains until they are gone, as for a child limit.
// A group deleted under a parent that still has state is linked to that parent, so that it
// is not counted next to its own tree.
func (idx *peerIndex) addObjectless(namespace string) {
	queue := make([]fwk.EntityKey, 0, len(idx.groups))
	for _, g := range idx.groups {
		if g.key.GetType() == fwk.CompositePodGroupKeyType {
			queue = append(queue, g.key)
		}
	}
	for len(queue) > 0 {
		parent := queue[0]
		queue = queue[1:]
		state, err := idx.lister.CompositePodGroupStates().Get(parent.GetNamespace(), parent.GetName())
		if err != nil {
			continue
		}
		for _, child := range state.GetDetachedChildren() {
			if _, known := idx.byKey[child]; known {
				continue
			}
			idx.add(&peerGroup{key: child, parent: &parent, objectless: true})
			if child.GetType() == fwk.CompositePodGroupKeyType {
				queue = append(queue, child)
			}
		}
	}
	for _, key := range idx.lister.PodGroupStates().ListWithoutObject(namespace) {
		if _, known := idx.byKey[key]; !known {
			idx.add(&peerGroup{key: key, objectless: true})
		}
	}
}

// walkAncestors calls fn for each ancestor of the group, nearest first, until fn returns
// false. The walk is bounded, because the API does not reject a cycle of parents.
func (idx *peerIndex) walkAncestors(key fwk.EntityKey, fn func(ancestor fwk.EntityKey, known bool) bool) {
	g := idx.byKey[key]
	for range len(idx.byKey) + 1 {
		if g == nil || g.parent == nil {
			return
		}
		parent := idx.byKey[*g.parent]
		if !fn(*g.parent, parent != nil) {
			return
		}
		g = parent
	}
}

// isAncestor reports whether a is an ancestor of b.
func (idx *peerIndex) isAncestor(a, b fwk.EntityKey) bool {
	found := false
	idx.walkAncestors(b, func(ancestor fwk.EntityKey, _ bool) bool {
		found = ancestor == a
		return !found
	})
	return found
}

// sameBranch reports whether the groups are the same group or one is an ancestor of the other.
// Such groups share pods, so they never count against each other.
func (idx *peerIndex) sameBranch(a, b fwk.EntityKey) bool {
	return a == b || idx.isAncestor(a, b) || idx.isAncestor(b, a)
}

// labelsUnknown reports whether the group can have been selected through labels the
// snapshot does not hold: its own, or those of an ancestor whose object is not there.
func (idx *peerIndex) labelsUnknown(g *peerGroup) bool {
	if g.objectless {
		return true
	}
	missing := false
	idx.walkAncestors(g.key, func(_ fwk.EntityKey, known bool) bool {
		missing = !known
		return known
	})
	return missing
}

// matches reports whether the selector of a peer limit selects the group.
func (idx *peerIndex) matches(selector labels.Selector, g *peerGroup) bool {
	return selector.Matches(g.labels) || idx.labelsUnknown(g)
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

// selected returns the groups the selector of owner's peer limit selects. A group is
// left out when it shares a branch with owner, or when one of its ancestors is selected too,
// so that one tree counts once.
func (idx *peerIndex) selected(owner fwk.EntityKey, selector labels.Selector) []*peerGroup {
	matches := sets.New[fwk.EntityKey]()
	for _, g := range idx.groups {
		if !idx.sameBranch(owner, g.key) && idx.matches(selector, g) {
			matches.Insert(g.key)
		}
	}
	var result []*peerGroup
	for _, g := range idx.groups {
		if !matches.Has(g.key) {
			continue
		}
		covered := false
		idx.walkAncestors(g.key, func(ancestor fwk.EntityKey, _ bool) bool {
			covered = matches.Has(ancestor)
			return !covered
		})
		if !covered {
			result = append(result, g)
		}
	}
	return result
}

// getPeerConstraints evaluates peer limits for the group.
// The first result is the group's own constraint with the number of selected groups in each
// domain, or nil. The second holds, per topology key, the domains the group must stay out of
// because a group that selects it is there and that group's limit is reached.
func (pl *TopologyPlacement) getPeerConstraints(pgi fwk.PodGroupInfo) (*childPlacementConstraint, map[string]sets.Set[string], error) {
	lister := pl.handle.SnapshotSharedLister()
	idx := newPeerIndex(lister, pgi.GetNamespace())
	self := idx.byKey[pgi.GetKey()]
	if self == nil || !idx.hasPeerLimit {
		return nil, nil, nil
	}
	idx.addObjectless(pgi.GetNamespace())

	var own *childPlacementConstraint
	if c := peersConstraint(self.topologySpread); c != nil {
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
		c := peersConstraint(g.topologySpread)
		if c == nil || idx.sameBranch(self.key, g.key) {
			continue
		}
		selector, err := metav1.LabelSelectorAsSelector(c.GroupSelector)
		if err != nil {
			// The constraint of another group is invalid. It is reported when that group is scheduled.
			continue
		}
		if !idx.matches(selector, self) {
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
		// The groups g selects are counted through its class. With a cycle of parents the
		// counts per tree are not defined, and the groups are listed for g alone.
		var class *peerClass
		var others []*peerGroup
		if *c.MaxGroupsPerDomain > 1 {
			if idx.hasCycle() {
				others = idx.selected(g.key, selector)
			} else if class, err = idx.class(selector, c.Key); err != nil {
				return nil, nil, err
			}
		}
		for domain := range held {
			if ownDomains.Has(domain) {
				// This group is already counted in the domain.
				continue
			}
			// g itself and this group.
			count := 2
			if class != nil {
				n, err := class.others(idx, g.key, self.key, domain)
				if err != nil {
					return nil, nil, err
				}
				count += n
			}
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
