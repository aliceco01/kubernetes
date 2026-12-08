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
	"fmt"

	v1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/helper"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/names"
	"k8s.io/kubernetes/pkg/scheduler/util"
)

const (
	// Name is the name of the plugin used in the plugin registry and configurations.
	Name = names.TopologyPlacementGenerator
)

// TopologyPlacement is a plugin that generates placements for a pod group based on its topology constraints.
type TopologyPlacement struct {
	handle                       fwk.Handle
	enableTopologyChildPlacement bool
}

var _ fwk.PlacementGeneratePlugin = &TopologyPlacement{}
var _ fwk.EnqueueExtensions = &TopologyPlacement{}

// New initializes a new plugin and returns it.
func New(_ context.Context, _ runtime.Object, fh fwk.Handle, fts feature.Features) (*TopologyPlacement, error) {
	return &TopologyPlacement{
		handle:                       fh,
		enableTopologyChildPlacement: fts.EnableTopologyChildPlacement,
	}, nil
}

// Name returns name of the plugin.
func (pl *TopologyPlacement) Name() string {
	return Name
}

// EventsToRegister returns the events that can create a placement for a group this plugin rejected:
// a node joining a domain, or a sibling's pod leaving one.
func (pl *TopologyPlacement) EventsToRegister(_ context.Context) ([]fwk.ClusterEventWithHint, error) {
	events := []fwk.ClusterEventWithHint{
		{Event: fwk.ClusterEvent{Resource: fwk.Node, ActionType: fwk.Add | fwk.UpdateNodeLabel}},
	}
	if pl.enableTopologyChildPlacement {
		events = append(events, fwk.ClusterEventWithHint{
			Event:          fwk.ClusterEvent{Resource: fwk.AssignedPod, ActionType: fwk.Delete},
			QueueingHintFn: pl.isSchedulableAfterAssignedPodDeleted,
		})
	}
	return events, nil
}

// isSchedulableAfterAssignedPodDeleted requeues a rejected pod when the deleted pod could have
// held a topology domain against its group. Only pods of a pod group in the same namespace can:
// a sibling's pod holds a domain of the parent's key, and the group's own pod pins it to one.
func (pl *TopologyPlacement) isSchedulableAfterAssignedPodDeleted(logger klog.Logger, pod *v1.Pod, oldObj, newObj interface{}) (fwk.QueueingHint, error) {
	deletedPod, _, err := util.As[*v1.Pod](oldObj, newObj)
	if err != nil {
		return fwk.Queue, err
	}
	if deletedPod.Namespace != pod.Namespace {
		logger.V(5).Info("Deleted pod is in another namespace and holds no domain for this pod's group", "pod", klog.KObj(pod), "deletedPod", klog.KObj(deletedPod))
		return fwk.QueueSkip, nil
	}
	if deletedPod.Spec.SchedulingGroup == nil || deletedPod.Spec.SchedulingGroup.PodGroupName == nil {
		logger.V(5).Info("Deleted pod is not in a pod group and holds no domain", "pod", klog.KObj(pod), "deletedPod", klog.KObj(deletedPod))
		return fwk.QueueSkip, nil
	}
	return fwk.Queue, nil
}

// childPlacementConstraint is the scope: Children constraint of a group's parent,
// together with how many siblings of the group already occupy each domain.
type childPlacementConstraint struct {
	key                string
	maxGroupsPerDomain int
	siblingsPerDomain  map[string]int
}

func (c *childPlacementConstraint) full(domain string) bool {
	return c.siblingsPerDomain[domain] >= c.maxGroupsPerDomain
}

// GeneratePlacements generates placements for a pod group based on the topology constraints in the pod group spec,
// and on the scope: Children constraint of its parent CompositePodGroup if there is one.
// It uses the parent placement to find the nodes that are available for placement.
func (pl *TopologyPlacement) GeneratePlacements(ctx context.Context, state fwk.PodGroupCycleState, podGroup fwk.PodGroupInfo, parentPlacement *fwk.Placement) (*fwk.GeneratePlacementsResult, *fwk.Status) {
	selfKey, hasSelf := pl.getTopologyKey(podGroup)

	var childConstraint *childPlacementConstraint
	if pl.enableTopologyChildPlacement {
		var err error
		childConstraint, err = pl.getChildPlacementConstraint(podGroup)
		if err != nil {
			return nil, fwk.AsStatus(fmt.Errorf("cannot evaluate parent topology constraint: %w", err))
		}
	}

	if !hasSelf && childConstraint == nil {
		// No topology constraints, return a single placement with no constraints.
		return &fwk.GeneratePlacementsResult{Placements: []*fwk.Placement{parentPlacement}}, nil
	}

	scheduledPods, err := pl.getScheduledPods(podGroup)
	if err != nil {
		return nil, fwk.AsStatus(err)
	}

	var requiredSelfDomain, requiredChildDomain *string
	if len(scheduledPods) > 0 {
		if hasSelf {
			domain, err := pl.getScheduledPodsTopologyDomain(selfKey, scheduledPods)
			if err != nil {
				return nil, fwk.AsStatus(fmt.Errorf("cannot determine domain for already scheduled pods: %w", err))
			}
			requiredSelfDomain = &domain
		}
	}
	if childConstraint != nil {
		// A child counts once, in one domain of the parent's key, so it stays where its pods already are.
		// That includes pods of its deleted descendants, which siblings count against it as well.
		occupyingPods, err := pl.getOccupyingPods(podGroup)
		if err != nil {
			return nil, fwk.AsStatus(err)
		}
		if len(occupyingPods) > 0 {
			domain, err := pl.getScheduledPodsTopologyDomain(childConstraint.key, occupyingPods)
			if err != nil {
				return nil, fwk.AsStatus(fmt.Errorf("cannot determine parent constraint domain for already scheduled pods: %w", err))
			}
			requiredChildDomain = &domain
		}
	}

	type domainKey struct {
		self  string
		child string
	}
	nodesPerDomain := make(map[domainKey][]fwk.NodeInfo)
	for _, node := range parentPlacement.Nodes {
		labels := node.Node().Labels
		var key domainKey
		if hasSelf {
			domain := labels[selfKey]
			if domain == "" || (requiredSelfDomain != nil && *requiredSelfDomain != domain) {
				continue
			}
			key.self = domain
		}
		if childConstraint != nil {
			domain := labels[childConstraint.key]
			if domain == "" || (requiredChildDomain != nil && *requiredChildDomain != domain) {
				continue
			}
			// A group that already has pods in this domain is counted there, so more of its pods
			// don't change the count. It keeps its domain even if siblings overfilled it, for example
			// while the feature gate was off. Otherwise its remaining pods could never be placed.
			if requiredChildDomain == nil && childConstraint.full(domain) {
				continue
			}
			key.child = domain
		}
		nodesPerDomain[key] = append(nodesPerDomain[key], node)
	}

	placements := make([]*fwk.Placement, 0, len(nodesPerDomain))
	for key, nodes := range nodesPerDomain {
		placements = append(placements, &fwk.Placement{
			Name:  placementName(key.self, key.child, hasSelf, childConstraint != nil && (!hasSelf || childConstraint.key != selfKey)),
			Nodes: nodes,
		})
	}

	return &fwk.GeneratePlacementsResult{Placements: placements}, nil
}

// placementName names a placement after its domains. Label values can't contain ":",
// so the joined name is unambiguous. "/" is reserved for merging placements across plugins.
func placementName(selfDomain, childDomain string, hasSelf, hasDistinctChild bool) string {
	switch {
	case hasSelf && hasDistinctChild:
		return childDomain + ":" + selfDomain
	case hasSelf:
		return selfDomain
	default:
		return childDomain
	}
}

func (pl *TopologyPlacement) getScheduledPodsTopologyDomain(topologyKey string, scheduledPods []*v1.Pod) (string, error) {
	topologyDomain := ""
	for _, pod := range scheduledPods {
		node, err := pl.handle.SnapshotSharedLister().NodeInfos().Get(pod.Spec.NodeName)
		if err != nil {
			return "", fmt.Errorf("getting node for pod %v: %w", klog.KObj(pod), err)
		}
		domain, ok := node.Node().Labels[topologyKey]
		if !ok {
			return "", fmt.Errorf("no topology domain found for pod %v", klog.KObj(pod))
		}
		// An empty label value is treated as a node labeling mistake, not as a domain.
		if domain == "" {
			return "", fmt.Errorf("empty topology domain found for pod %v", klog.KObj(pod))
		}
		if topologyDomain != "" && topologyDomain != domain {
			return "", fmt.Errorf("more than 1 domain found for pod group: %q, %q", topologyDomain, domain)
		}
		topologyDomain = domain
	}
	return topologyDomain, nil
}

// getTopologyKey returns the key of the group's own (scope: Self) topology constraint if there's any specified.
func (pl *TopologyPlacement) getTopologyKey(pgi fwk.PodGroupInfo) (string, bool) {
	var constraints []schedulingv1beta1.TopologyConstraint
	if pg := pgi.GetPodGroup(); pg != nil {
		if pg.Spec.SchedulingConstraints != nil {
			constraints = pg.Spec.SchedulingConstraints.Topology
		}
	} else if cpg := pgi.GetCompositePodGroup(); cpg != nil {
		if cpg.Spec.SchedulingConstraints != nil {
			constraints = cpg.Spec.SchedulingConstraints.Topology
		}
	}
	for _, c := range constraints {
		// A Children constraint is enforced on the children, never on the group itself,
		// including when the feature gate is off and the field was stored earlier.
		if isChildrenScope(c) {
			continue
		}
		return c.Key, true
	}
	return "", false
}

func isChildrenScope(c schedulingv1beta1.TopologyConstraint) bool {
	return c.Scope != nil && *c.Scope == schedulingv1beta1.TopologyConstraintScopeChildren
}

// getChildPlacementConstraint returns the scope: Children constraint of the group's parent, if any,
// with the number of siblings that have scheduled or assumed pods in each domain of its key.
// Siblings assumed earlier in the same scheduling cycle are visible because AssumePod updates
// the pod group states of the snapshot.
func (pl *TopologyPlacement) getChildPlacementConstraint(pgi fwk.PodGroupInfo) (*childPlacementConstraint, error) {
	var parentName *string
	if pg := pgi.GetPodGroup(); pg != nil {
		parentName = pg.Spec.ParentCompositePodGroupName
	} else if cpg := pgi.GetCompositePodGroup(); cpg != nil {
		parentName = cpg.Spec.ParentCompositePodGroupName
	}
	if parentName == nil {
		return nil, nil
	}

	lister := pl.handle.SnapshotSharedLister()
	parent, err := lister.CompositePodGroups().Get(pgi.GetNamespace(), *parentName)
	if err != nil {
		return nil, fmt.Errorf("getting parent composite pod group %s/%s: %w", pgi.GetNamespace(), *parentName, err)
	}
	if parent.Spec.SchedulingConstraints == nil {
		return nil, nil
	}

	var constraint *childPlacementConstraint
	for _, c := range parent.Spec.SchedulingConstraints.Topology {
		if isChildrenScope(c) && c.MaxGroupsPerDomain != nil {
			constraint = &childPlacementConstraint{
				key:                c.Key,
				maxGroupsPerDomain: int(*c.MaxGroupsPerDomain),
				siblingsPerDomain:  make(map[string]int),
			}
			break
		}
	}
	if constraint == nil {
		return nil, nil
	}

	parentState, err := lister.CompositePodGroupStates().Get(pgi.GetNamespace(), *parentName)
	if err != nil {
		return nil, fmt.Errorf("getting state of parent composite pod group %s/%s: %w", pgi.GetNamespace(), *parentName, err)
	}
	nodeInfos := lister.NodeInfos()
	// Detached siblings are groups whose API object is gone while their pods are still
	// in the cache. Those pods hold their domain until they terminate.
	siblings := append(parentState.GetChildren(), parentState.GetDetachedChildren()...)
	for _, sibling := range siblings {
		if sibling == pgi.GetKey() {
			continue
		}
		domains := sets.New[string]()
		podGroupStates, err := leafPodGroupStates(lister, sibling)
		if err != nil {
			return nil, err
		}
		for _, podGroupState := range podGroupStates {
			for _, pod := range podGroupState.ScheduledPods() {
				node, err := nodeInfos.Get(pod.Spec.NodeName)
				if err != nil {
					// A pod on a node outside the snapshot holds no domain the scheduler can place into.
					continue
				}
				if domain := node.Node().Labels[constraint.key]; domain != "" {
					domains.Insert(domain)
				}
			}
		}
		for domain := range domains {
			constraint.siblingsPerDomain[domain]++
		}
	}
	// A pod group with running pods whose object was deleted before the scheduler started
	// can have been a child of this parent. The link is gone with the object, so each such
	// group in the namespace counts as a sibling until its pods are gone.
	for _, podGroupState := range lister.PodGroupStates().ListUnobserved(pgi.GetNamespace()) {
		domains := sets.New[string]()
		for _, pod := range podGroupState.ScheduledPods() {
			node, err := nodeInfos.Get(pod.Spec.NodeName)
			if err != nil {
				continue
			}
			if domain := node.Node().Labels[constraint.key]; domain != "" {
				domains.Insert(domain)
			}
		}
		for domain := range domains {
			constraint.siblingsPerDomain[domain]++
		}
	}
	return constraint, nil
}

func (pl *TopologyPlacement) getScheduledPods(podGroup fwk.PodGroupInfo) ([]*v1.Pod, error) {
	var results []*v1.Pod
	for podGroupState, err := range helper.GetPodGroupStates(pl.handle.SnapshotSharedLister(), podGroup.GetKey()) {
		if err != nil {
			return nil, err
		}
		results = append(results, podGroupState.ScheduledPods()...)
	}
	return results, nil
}

// getOccupyingPods returns the scheduled and assumed pods that make the group hold a domain of
// its parent's Children constraint: its own, and those of descendants whose API object was deleted.
// It uses the same traversal as the sibling count in getChildPlacementConstraint.
func (pl *TopologyPlacement) getOccupyingPods(podGroup fwk.PodGroupInfo) ([]*v1.Pod, error) {
	podGroupStates, err := leafPodGroupStates(pl.handle.SnapshotSharedLister(), podGroup.GetKey())
	if err != nil {
		return nil, err
	}
	var results []*v1.Pod
	for _, podGroupState := range podGroupStates {
		results = append(results, podGroupState.ScheduledPods()...)
	}
	return results, nil
}

// leafPodGroupStates returns the states of all leaf pod groups under key,
// including those under detached children.
func leafPodGroupStates(lister fwk.SharedLister, key fwk.EntityKey) ([]fwk.PodGroupState, error) {
	if key.GetType() != fwk.CompositePodGroupKeyType {
		state, err := lister.PodGroupStates().Get(key.GetNamespace(), key.GetName())
		if err != nil {
			return nil, err
		}
		return []fwk.PodGroupState{state}, nil
	}
	cpgState, err := lister.CompositePodGroupStates().Get(key.GetNamespace(), key.GetName())
	if err != nil {
		return nil, err
	}
	var states []fwk.PodGroupState
	for _, child := range append(cpgState.GetChildren(), cpgState.GetDetachedChildren()...) {
		childStates, err := leafPodGroupStates(lister, child)
		if err != nil {
			return nil, err
		}
		states = append(states, childStates...)
	}
	return states, nil
}
