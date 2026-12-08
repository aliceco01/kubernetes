/*
Copyright 2025 The Kubernetes Authors.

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

package workload

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage/names"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/kubernetes/pkg/api/legacyscheme"
	"k8s.io/kubernetes/pkg/apis/scheduling"
	"k8s.io/kubernetes/pkg/apis/scheduling/validation"
	"k8s.io/kubernetes/pkg/features"
)

// workloadStrategy implements behavior for Workload objects.
type workloadStrategy struct {
	rest.DeclarativeValidation
	names.NameGenerator
}

// Strategy is the default logic that applies when creating and updating Workload objects.
var Strategy = workloadStrategy{rest.DeclarativeValidation{Scheme: legacyscheme.Scheme}, names.SimpleNameGenerator}

func (workloadStrategy) NamespaceScoped() bool {
	return true
}

func (workloadStrategy) PrepareForCreate(ctx context.Context, obj runtime.Object) {
	dropDisabledWorkloadFields(obj.(*scheduling.Workload), nil)
}

func (workloadStrategy) Validate(ctx context.Context, obj runtime.Object) field.ErrorList {
	workloadScheduling := obj.(*scheduling.Workload)
	return validation.ValidateWorkload(workloadScheduling)
}

// DeclarativeValidationConfig declares the options referenced by this type's tags,
// mapped to whether each is enabled.
func (workloadStrategy) DeclarativeValidationConfig(ctx context.Context, obj, oldObj runtime.Object) rest.DeclarativeValidationConfig {
	return rest.DeclarativeValidationConfig{Options: map[string]bool{
		string(features.TopologyAwareWorkloadScheduling): utilfeature.DefaultFeatureGate.Enabled(features.TopologyAwareWorkloadScheduling),
		string(features.DRAWorkloadResourceClaims):       utilfeature.DefaultFeatureGate.Enabled(features.DRAWorkloadResourceClaims),
		string(features.CompositePodGroup):               utilfeature.DefaultFeatureGate.Enabled(features.CompositePodGroup),
	}}
}

func (workloadStrategy) WarningsOnCreate(ctx context.Context, obj runtime.Object) []string {
	workload := obj.(*scheduling.Workload)
	var warnings []string
	fldPath := field.NewPath("spec", "podGroupTemplates")
	for i, template := range workload.Spec.PodGroupTemplates {
		if template.SchedulingConstraints != nil {
			warnings = append(warnings, topologyScopeWarnings(template.SchedulingConstraints.Topology, fldPath.Index(i).Child("schedulingConstraints", "topology"))...)
		}
	}
	fldPath = field.NewPath("spec", "compositePodGroupTemplates")
	for i, template := range workload.Spec.CompositePodGroupTemplates {
		if template.SchedulingConstraints != nil {
			warnings = append(warnings, topologyScopeWarnings(template.SchedulingConstraints.Topology, fldPath.Index(i).Child("schedulingConstraints", "topology"))...)
		}
		for j, nested := range template.PodGroupTemplates {
			if nested.SchedulingConstraints != nil {
				warnings = append(warnings, topologyScopeWarnings(nested.SchedulingConstraints.Topology, fldPath.Index(i).Child("podGroupTemplates").Index(j).Child("schedulingConstraints", "topology"))...)
			}
		}
	}
	return warnings
}

// olderSchedulerScopeWarning returns how a kube-scheduler that does not know the scope
// field reads a constraint with the given scope, or "" when it reads it the same way.
func olderSchedulerScopeWarning(scope *scheduling.TopologyConstraintScope) string {
	if scope == nil {
		return ""
	}
	switch *scope {
	case scheduling.TopologyConstraintScopeChildren:
		return `kube-scheduler versions older than v1.39 read a constraint with scope "Children" as co-location of all children in one domain`
	case scheduling.TopologyConstraintScopePods:
		return `kube-scheduler versions older than v1.39 read a constraint with scope "Pods" as co-location of all pods of the group in one domain`
	case scheduling.TopologyConstraintScopePeers:
		return `kube-scheduler versions older than v1.39 read a constraint with scope "Peers" as co-location only and do not limit the groups in the domain`
	}
	return ""
}

// topologyScopeWarnings returns the warnings for the constraints under fldPath.
func topologyScopeWarnings(constraints []scheduling.TopologyConstraint, fldPath *field.Path) []string {
	var warnings []string
	for i, c := range constraints {
		if w := olderSchedulerScopeWarning(c.Scope); w != "" {
			warnings = append(warnings, fmt.Sprintf("%s: %s", fldPath.Index(i).Child("scope"), w))
		}
	}
	return warnings
}

func (workloadStrategy) Canonicalize(obj runtime.Object) {}

func (workloadStrategy) AllowCreateOnUpdate(ctx context.Context) bool {
	return false
}

func (workloadStrategy) PrepareForUpdate(ctx context.Context, obj, old runtime.Object) {
	dropDisabledWorkloadFields(obj.(*scheduling.Workload), old.(*scheduling.Workload))
}

func (workloadStrategy) ValidateUpdate(ctx context.Context, obj, old runtime.Object) field.ErrorList {
	return validation.ValidateWorkloadUpdate(obj.(*scheduling.Workload), old.(*scheduling.Workload))
}

func (workloadStrategy) WarningsOnUpdate(ctx context.Context, obj, old runtime.Object) []string {
	return nil
}

func (workloadStrategy) AllowUnconditionalUpdate(ctx context.Context) bool {
	return false
}

// dropDisabledWorkloadFields removes fields which are covered by a feature gate.
func dropDisabledWorkloadFields(workload, oldWorkload *scheduling.Workload) {
	var workloadSpec, oldWorkloadSpec *scheduling.WorkloadSpec
	if workload != nil {
		workloadSpec = &workload.Spec
	}
	if oldWorkload != nil {
		oldWorkloadSpec = &oldWorkload.Spec
	}
	dropDisabledWorkloadSpecFields(workloadSpec, oldWorkloadSpec)
}

func dropDisabledWorkloadSpecFields(workloadSpec, oldWorkloadSpec *scheduling.WorkloadSpec) {
	var templates, oldTemplates []scheduling.PodGroupTemplate
	if workloadSpec != nil {
		templates = workloadSpec.PodGroupTemplates
	}
	if oldWorkloadSpec != nil {
		oldTemplates = oldWorkloadSpec.PodGroupTemplates
	}
	dropDisabledPodGroupTemplatesFields(templates, oldTemplates)

	var cpgTemplates, oldCpgTemplates []scheduling.CompositePodGroupTemplate
	if workloadSpec != nil {
		cpgTemplates = workloadSpec.CompositePodGroupTemplates
	}
	if oldWorkloadSpec != nil {
		oldCpgTemplates = oldWorkloadSpec.CompositePodGroupTemplates
	}
	if !utilfeature.DefaultFeatureGate.Enabled(features.CompositePodGroup) {
		if oldWorkloadSpec == nil || len(oldWorkloadSpec.CompositePodGroupTemplates) == 0 {
			if workloadSpec != nil {
				workloadSpec.CompositePodGroupTemplates = nil
			}
		}
	}
	dropDisabledCompositePodGroupTemplatesFields(cpgTemplates, oldCpgTemplates)
}

func dropDisabledPodGroupTemplatesFields(templates, oldTemplates []scheduling.PodGroupTemplate) {
	m := len(oldTemplates)
	for i := range templates {
		var oldTemplate *scheduling.PodGroupTemplate
		if i < m {
			oldTemplate = &oldTemplates[i]
		}
		template := &templates[i]
		dropDisabledSchedulingConstraintsFields(template, oldTemplate)
		dropDisabledPodGroupTemplateTopologyChildPlacementFields(template, oldTemplate)
		dropDisabledDRAWorkloadResourceClaimsFields(template, oldTemplate)
	}
}

// dropDisabledPodGroupTemplateTopologyChildPlacementFields removes the scope and
// maxGroupsPerDomain of topology constraints from the PodGroupTemplate when the
// TopologyChildPlacement feature gate is disabled and the old template did not use them.
// An entry with scope Children is removed as a whole.
func dropDisabledPodGroupTemplateTopologyChildPlacementFields(template, oldTemplate *scheduling.PodGroupTemplate) {
	if utilfeature.DefaultFeatureGate.Enabled(features.TopologyChildPlacement) || podGroupTemplateTopologyChildPlacementInUse(oldTemplate) {
		return
	}
	if template.SchedulingConstraints == nil {
		return
	}
	kept := template.SchedulingConstraints.Topology[:0]
	for _, c := range template.SchedulingConstraints.Topology {
		if c.Scope != nil && *c.Scope != scheduling.TopologyConstraintScopeSelf {
			continue
		}
		c.Scope = nil
		c.MaxGroupsPerDomain = nil
		c.MaxPodsPerDomain = nil
		c.GroupSelector = nil
		kept = append(kept, c)
	}
	template.SchedulingConstraints.Topology = kept
}

func podGroupTemplateTopologyChildPlacementInUse(template *scheduling.PodGroupTemplate) bool {
	if template == nil || template.SchedulingConstraints == nil {
		return false
	}
	for _, c := range template.SchedulingConstraints.Topology {
		if c.Scope != nil || c.MaxGroupsPerDomain != nil || c.MaxPodsPerDomain != nil || c.GroupSelector != nil {
			return true
		}
	}
	return false
}

func dropDisabledCompositePodGroupTemplatesFields(templates, oldTemplates []scheduling.CompositePodGroupTemplate) {
	oldTemplatesMap := make(map[string]*scheduling.CompositePodGroupTemplate)
	for i := range oldTemplates {
		oldTemplatesMap[oldTemplates[i].Name] = &oldTemplates[i]
	}
	for i := range templates {
		template := &templates[i]
		oldTemplate := oldTemplatesMap[template.Name]

		var cpgTemplates, oldCpgTemplates []scheduling.CompositePodGroupTemplate
		cpgTemplates = template.CompositePodGroupTemplates
		if oldTemplate != nil {
			oldCpgTemplates = oldTemplate.CompositePodGroupTemplates
		}
		if !utilfeature.DefaultFeatureGate.Enabled(features.CompositePodGroup) {
			if oldTemplate == nil || len(oldTemplate.CompositePodGroupTemplates) == 0 {
				template.CompositePodGroupTemplates = nil
			}
		}
		dropDisabledCompositePodGroupTemplatesFields(cpgTemplates, oldCpgTemplates)
		dropDisabledTopologyChildPlacementFields(template, oldTemplate)

		var pgTemplates, oldPgTemplates []scheduling.PodGroupTemplate
		pgTemplates = template.PodGroupTemplates
		if oldTemplate != nil {
			oldPgTemplates = oldTemplate.PodGroupTemplates
		}
		dropDisabledPodGroupTemplatesFields(pgTemplates, oldPgTemplates)
	}
}

// dropDisabledSchedulingConstraintsFields drops the SchedulingConstraints field
// from the PodGroupTemplate if the TopologyAwareWorkloadScheduling feature gate is disabled.
func dropDisabledSchedulingConstraintsFields(template, oldTemplate *scheduling.PodGroupTemplate) {
	if utilfeature.DefaultFeatureGate.Enabled(features.TopologyAwareWorkloadScheduling) || schedulingConstraintsInUse(oldTemplate) {
		return
	}
	template.SchedulingConstraints = nil
}

// dropDisabledDRAWorkloadResourceClaimsFields removes resource claim references from
// podGroupTemplates unless they are already used by the old Workload spec.
func dropDisabledDRAWorkloadResourceClaimsFields(template, oldTemplate *scheduling.PodGroupTemplate) {
	if utilfeature.DefaultFeatureGate.Enabled(features.DRAWorkloadResourceClaims) || draWorkloadResourceClaimsInUse(oldTemplate) {
		return
	}
	template.ResourceClaims = nil
}

// dropDisabledTopologyChildPlacementFields removes child placement settings from the
// CompositePodGroupTemplate when the TopologyChildPlacement feature gate is disabled and
// the old template did not use them. A Children constraint is removed as a whole: clearing
// only scope would turn it into a Self constraint and co-locate all children in one domain.
func dropDisabledTopologyChildPlacementFields(template, oldTemplate *scheduling.CompositePodGroupTemplate) {
	if utilfeature.DefaultFeatureGate.Enabled(features.TopologyChildPlacement) || topologyChildPlacementInUse(oldTemplate) {
		return
	}
	if template.SchedulingConstraints == nil {
		return
	}
	kept := template.SchedulingConstraints.Topology[:0]
	for _, c := range template.SchedulingConstraints.Topology {
		if c.Scope != nil && *c.Scope != scheduling.TopologyConstraintScopeSelf {
			continue
		}
		c.Scope = nil
		c.MaxGroupsPerDomain = nil
		c.MaxPodsPerDomain = nil
		c.GroupSelector = nil
		kept = append(kept, c)
	}
	template.SchedulingConstraints.Topology = kept
}

func topologyChildPlacementInUse(template *scheduling.CompositePodGroupTemplate) bool {
	if template == nil || template.SchedulingConstraints == nil {
		return false
	}
	for _, c := range template.SchedulingConstraints.Topology {
		if c.Scope != nil || c.MaxGroupsPerDomain != nil || c.MaxPodsPerDomain != nil || c.GroupSelector != nil {
			return true
		}
	}
	return false
}

func schedulingConstraintsInUse(pgt *scheduling.PodGroupTemplate) bool {
	return pgt != nil && pgt.SchedulingConstraints != nil
}

func draWorkloadResourceClaimsInUse(pgt *scheduling.PodGroupTemplate) bool {
	return pgt != nil && len(pgt.ResourceClaims) > 0
}
