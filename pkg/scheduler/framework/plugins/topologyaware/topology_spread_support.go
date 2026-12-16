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
	"k8s.io/apimachinery/pkg/util/sets"
	fwk "k8s.io/kube-scheduler/framework"
)

// The topologySpread types this scheduler enforces on each kind of group.
var (
	podGroupTopologySpreadTypes = sets.New(
		schedulingv1beta1.PodGroupTopologySpreadPeerGroups,
		schedulingv1beta1.PodGroupTopologySpreadPods,
	)
	compositePodGroupTopologySpreadTypes = sets.New(
		schedulingv1beta1.PodGroupTopologySpreadChildGroups,
		schedulingv1beta1.PodGroupTopologySpreadPeerGroups,
	)
)

// unenforceableConstraint returns the first constraint this scheduler cannot enforce on a
// group that takes the supported types: its type is not one of them, or a field its type
// requires is not set. API validation rejects both, so such a constraint comes from an
// API server that knows a type this scheduler does not.
func unenforceableConstraint(topologySpread []schedulingv1beta1.PodGroupTopologySpreadConstraint, supported sets.Set[schedulingv1beta1.PodGroupTopologySpreadType]) *schedulingv1beta1.PodGroupTopologySpreadConstraint {
	for i := range topologySpread {
		c := &topologySpread[i]
		if !supported.Has(c.Type) {
			return c
		}
		switch c.Type {
		case schedulingv1beta1.PodGroupTopologySpreadChildGroups:
			if c.MaxGroupsPerDomain == nil {
				return c
			}
		case schedulingv1beta1.PodGroupTopologySpreadPeerGroups:
			if c.MaxGroupsPerDomain == nil || c.GroupSelector == nil {
				return c
			}
		case schedulingv1beta1.PodGroupTopologySpreadPods:
			if c.MaxPodsPerDomain == nil {
				return c
			}
		}
	}
	return nil
}

// unenforceableTopologySpread returns a status when the group, or a CompositePodGroup above
// it, has a topology spread constraint this scheduler cannot enforce. Every constraint is a
// hard limit, so the group stays pending instead of being placed without it.
// Exactly one of pg and cpg is set.
func unenforceableTopologySpread(lister fwk.SharedLister, namespace string, pg *schedulingv1beta1.PodGroup, cpg *schedulingv1beta1.CompositePodGroup) *fwk.Status {
	status := func(c *schedulingv1beta1.PodGroupTopologySpreadConstraint, kind, name string) *fwk.Status {
		return fwk.NewStatus(fwk.UnschedulableAndUnresolvable, fmt.Sprintf("topology spread constraint of type %q on %s %q cannot be enforced by this scheduler", c.Type, kind, name))
	}
	checkComposite := func(group *schedulingv1beta1.CompositePodGroup) *fwk.Status {
		if group.Spec.SchedulingConstraints == nil {
			return nil
		}
		if c := unenforceableConstraint(group.Spec.SchedulingConstraints.TopologySpread, compositePodGroupTopologySpreadTypes); c != nil {
			return status(c, "CompositePodGroup", group.Name)
		}
		return nil
	}

	var parent *string
	switch {
	case pg != nil:
		if pg.Spec.SchedulingConstraints != nil {
			if c := unenforceableConstraint(pg.Spec.SchedulingConstraints.TopologySpread, podGroupTopologySpreadTypes); c != nil {
				return status(c, "PodGroup", pg.Name)
			}
		}
		parent = pg.Spec.ParentCompositePodGroupName
	case cpg != nil:
		if s := checkComposite(cpg); s != nil {
			return s
		}
		parent = cpg.Spec.ParentCompositePodGroupName
	}
	// The walk is bounded, because the API does not reject a cycle of parents.
	visited := sets.New[string]()
	for parent != nil && !visited.Has(*parent) {
		visited.Insert(*parent)
		ancestor, err := lister.CompositePodGroups().Get(namespace, *parent)
		if err != nil {
			// A parent that is not in the snapshot has no constraints to read.
			return nil
		}
		if s := checkComposite(ancestor); s != nil {
			return s
		}
		parent = ancestor.Spec.ParentCompositePodGroupName
	}
	return nil
}
