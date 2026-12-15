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
	fwk "k8s.io/kube-scheduler/framework"
)

const (
	// podDomainLimitStateKey is the key in CycleState of the pre-computed data for a pod limit.
	podDomainLimitStateKey = "PreFilter" + Name

	// ErrReasonNoDomain is used when a node has no label for the key of the constraint.
	ErrReasonNoDomain = "node is not in a topology domain of the pod group's constraint"
	// ErrReasonDomainFull is used when the domain of a node already has the maximum number of pods of the pod group.
	ErrReasonDomainFull = "topology domain has the maximum number of pods of the pod group"
)

var _ fwk.PreFilterPlugin = &TopologyPlacement{}
var _ fwk.FilterPlugin = &TopologyPlacement{}
var _ fwk.SignPlugin = &TopologyPlacement{}

// podDomainLimitState holds how many pods of the pod's group are in each domain.
type podDomainLimitState struct {
	namespace        string
	podGroupName     string
	key              string
	maxPodsPerDomain int
	podsPerDomain    map[string]int
}

// Clone copies the counts, which AddPod and RemovePod change while preemption is evaluated.
func (s *podDomainLimitState) Clone() fwk.StateData {
	c := *s
	c.podsPerDomain = make(map[string]int, len(s.podsPerDomain))
	for domain, count := range s.podsPerDomain {
		c.podsPerDomain[domain] = count
	}
	return &c
}

func (s *podDomainLimitState) inGroup(pod *v1.Pod) bool {
	return pod.Namespace == s.namespace && pod.Spec.SchedulingGroup != nil &&
		pod.Spec.SchedulingGroup.PodGroupName != nil && *pod.Spec.SchedulingGroup.PodGroupName == s.podGroupName
}

// podsConstraint returns the pod limit of the pod group, if any.
func podsConstraint(pg *schedulingv1beta1.PodGroup) *schedulingv1beta1.TopologyDistributionConstraint {
	if pg.Spec.SchedulingConstraints == nil {
		return nil
	}
	for i := range pg.Spec.SchedulingConstraints.Distribution {
		c := &pg.Spec.SchedulingConstraints.Distribution[i]
		if c.Type == schedulingv1beta1.TopologyDistributionPods && c.MaxPodsPerDomain != nil {
			return c
		}
	}
	return nil
}

// podsConstraintSignature is the part of a pod signature that a pod limit adds.
type podsConstraintSignature struct {
	Namespace        string
	PodGroup         string
	Key              string
	MaxPodsPerDomain int32
}

// SignPod adds the pod limit of the pod's group to the signature, so that only
// pods of the same group share a batch. Within a batch the pods of the group that are placed
// can only fill domains, so the cached nodes include every feasible one, and Filter runs on
// the hinted node with the current counts before the hint is used.
func (pl *TopologyPlacement) SignPod(_ context.Context, pod *v1.Pod) ([]fwk.SignFragment, *fwk.Status) {
	if !pl.enablePodGroupTopologyDistribution || pod.Spec.SchedulingGroup == nil || pod.Spec.SchedulingGroup.PodGroupName == nil {
		return nil, nil
	}
	name := *pod.Spec.SchedulingGroup.PodGroupName
	pg, err := pl.handle.PodGroupManager().PodGroups().Get(pod.Namespace, name)
	if err != nil {
		// The constraints of the group are not known yet.
		return nil, fwk.NewStatus(fwk.Unschedulable, "pods of a pod group that is not in the cache are not signable")
	}
	constraint := podsConstraint(pg)
	if constraint == nil {
		return nil, nil
	}
	return []fwk.SignFragment{{
		Key: fwk.PodsConstraintSignerName,
		Value: podsConstraintSignature{
			Namespace:        pod.Namespace,
			PodGroup:         name,
			Key:              constraint.Key,
			MaxPodsPerDomain: *constraint.MaxPodsPerDomain,
		},
	}}, nil
}

// PreFilter counts the scheduled and assumed pods of the pod's group in each domain
// when the group has a pod limit. It rejects the pod when the group, or a group above it,
// has a distribution constraint this scheduler cannot enforce.
func (pl *TopologyPlacement) PreFilter(_ context.Context, state fwk.CycleState, pod *v1.Pod, _ []fwk.NodeInfo) (*fwk.PreFilterResult, *fwk.Status) {
	if !pl.enablePodGroupTopologyDistribution || pod.Spec.SchedulingGroup == nil || pod.Spec.SchedulingGroup.PodGroupName == nil {
		return nil, fwk.NewStatus(fwk.Skip)
	}
	lister := pl.handle.SnapshotSharedLister()
	name := *pod.Spec.SchedulingGroup.PodGroupName
	pg, err := lister.PodGroups().Get(pod.Namespace, name)
	if err != nil {
		// Without the PodGroup object there is no constraint to enforce.
		return nil, fwk.NewStatus(fwk.Skip)
	}
	// A pod is also rejected here, because not every pod of a group is scheduled
	// through a placement.
	if status := unenforceableDistribution(lister, pod.Namespace, pg, nil); status != nil {
		return nil, status
	}
	constraint := podsConstraint(pg)
	if constraint == nil {
		return nil, fwk.NewStatus(fwk.Skip)
	}
	podGroupState, err := lister.PodGroupStates().Get(pod.Namespace, name)
	if err != nil {
		return nil, fwk.AsStatus(fmt.Errorf("getting state of pod group %s/%s: %w", pod.Namespace, name, err))
	}
	s := &podDomainLimitState{
		namespace:        pod.Namespace,
		podGroupName:     name,
		key:              constraint.Key,
		maxPodsPerDomain: int(*constraint.MaxPodsPerDomain),
		podsPerDomain:    make(map[string]int),
	}
	nodeInfos := lister.NodeInfos()
	for _, scheduled := range podGroupState.ScheduledPods() {
		if scheduled.UID == pod.UID {
			continue
		}
		node, err := nodeInfos.Get(scheduled.Spec.NodeName)
		if err != nil {
			// A pod on a node outside the snapshot holds no domain the scheduler can place into.
			continue
		}
		if domain := node.Node().Labels[s.key]; domain != "" {
			s.podsPerDomain[domain]++
		}
	}
	state.Write(podDomainLimitStateKey, s)
	return nil, nil
}

// PreFilterExtensions returns the extensions that keep the counts current during preemption.
func (pl *TopologyPlacement) PreFilterExtensions() fwk.PreFilterExtensions {
	return pl
}

// AddPod adds a pod of the same group to the count of its node's domain.
func (pl *TopologyPlacement) AddPod(_ context.Context, state fwk.CycleState, _ *v1.Pod, podInfoToAdd fwk.PodInfo, nodeInfo fwk.NodeInfo) *fwk.Status {
	return updatePodDomainLimitState(state, podInfoToAdd.GetPod(), nodeInfo, 1)
}

// RemovePod removes a pod of the same group from the count of its node's domain.
func (pl *TopologyPlacement) RemovePod(_ context.Context, state fwk.CycleState, _ *v1.Pod, podInfoToRemove fwk.PodInfo, nodeInfo fwk.NodeInfo) *fwk.Status {
	return updatePodDomainLimitState(state, podInfoToRemove.GetPod(), nodeInfo, -1)
}

func updatePodDomainLimitState(state fwk.CycleState, pod *v1.Pod, nodeInfo fwk.NodeInfo, delta int) *fwk.Status {
	s, err := getPodDomainLimitState(state)
	if err != nil {
		return fwk.AsStatus(err)
	}
	if !s.inGroup(pod) {
		return nil
	}
	if domain := nodeInfo.Node().Labels[s.key]; domain != "" {
		s.podsPerDomain[domain] += delta
	}
	return nil
}

func getPodDomainLimitState(state fwk.CycleState) (*podDomainLimitState, error) {
	c, err := state.Read(podDomainLimitStateKey)
	if err != nil {
		return nil, fmt.Errorf("reading %q from cycleState: %w", podDomainLimitStateKey, err)
	}
	s, ok := c.(*podDomainLimitState)
	if !ok {
		return nil, fmt.Errorf("%+v can't be converted to podDomainLimitState", c)
	}
	return s, nil
}

// Filter rejects a node whose domain already has maxPodsPerDomain pods of the pod's group.
func (pl *TopologyPlacement) Filter(_ context.Context, state fwk.CycleState, _ *v1.Pod, nodeInfo fwk.NodeInfo) *fwk.Status {
	s, err := getPodDomainLimitState(state)
	if err != nil {
		return fwk.AsStatus(err)
	}
	domain := nodeInfo.Node().Labels[s.key]
	if domain == "" {
		return fwk.NewStatus(fwk.UnschedulableAndUnresolvable, ErrReasonNoDomain)
	}
	if s.podsPerDomain[domain] >= s.maxPodsPerDomain {
		return fwk.NewStatus(fwk.Unschedulable, ErrReasonDomainFull)
	}
	return nil
}
