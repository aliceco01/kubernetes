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

package compositepodgroup

import (
	"context"
	"fmt"

	"sigs.k8s.io/structured-merge-diff/v7/fieldpath"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

type compositePodGroupStrategy struct {
	rest.DeclarativeValidation
	names.NameGenerator
}

func NewStrategy() *compositePodGroupStrategy {
	return &compositePodGroupStrategy{
		rest.DeclarativeValidation{Scheme: legacyscheme.Scheme},
		names.SimpleNameGenerator,
	}
}

func (*compositePodGroupStrategy) NamespaceScoped() bool {
	return true
}

func (*compositePodGroupStrategy) GetResetFields() map[fieldpath.APIVersion]*fieldpath.Set {
	fields := map[fieldpath.APIVersion]*fieldpath.Set{
		"scheduling.k8s.io/v1beta1": fieldpath.NewSet(
			fieldpath.MakePathOrDie("status"),
		),
		"scheduling.k8s.io/v1alpha3": fieldpath.NewSet(
			fieldpath.MakePathOrDie("status"),
		),
	}
	return fields
}

func (*compositePodGroupStrategy) PrepareForCreate(ctx context.Context, obj runtime.Object) {
	cpg := obj.(*scheduling.CompositePodGroup)
	// Status must not be set by user on create.
	cpg.Status = scheduling.CompositePodGroupStatus{}
	dropDisabledTopologyChildPlacementFields(&cpg.Spec, nil)
}

func (*compositePodGroupStrategy) Validate(ctx context.Context, obj runtime.Object) field.ErrorList {
	cpg := obj.(*scheduling.CompositePodGroup)
	return validation.ValidateCompositePodGroup(cpg)
}

// DeclarativeValidationConfig declares the options referenced by this type's tags,
// mapped to whether each is enabled.
func (*compositePodGroupStrategy) DeclarativeValidationConfig(ctx context.Context, obj, oldObj runtime.Object) rest.DeclarativeValidationConfig {
	return rest.DeclarativeValidationConfig{Options: map[string]bool{
		string(features.CompositePodGroup): utilfeature.DefaultFeatureGate.Enabled(features.CompositePodGroup),
	}}
}

func (*compositePodGroupStrategy) WarningsOnCreate(ctx context.Context, obj runtime.Object) []string {
	cpg := obj.(*scheduling.CompositePodGroup)
	return childPlacementWarnings(cpg.Spec.SchedulingConstraints, field.NewPath("spec", "schedulingConstraints"))
}

// childPlacementWarnings warns about constraints with a scope other than Self, which a
// kube-scheduler that does not know the scope field reads as constraints on the group itself.
func childPlacementWarnings(constraints *scheduling.CompositePodGroupSchedulingConstraints, fldPath *field.Path) []string {
	if constraints == nil {
		return nil
	}
	return topologyScopeWarnings(constraints.Topology, fldPath.Child("topology"))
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

func (*compositePodGroupStrategy) Canonicalize(obj runtime.Object) {}

func (*compositePodGroupStrategy) AllowCreateOnUpdate(ctx context.Context) bool {
	return false
}

func (*compositePodGroupStrategy) PrepareForUpdate(ctx context.Context, obj, old runtime.Object) {
	newCPG := obj.(*scheduling.CompositePodGroup)
	oldCPG := old.(*scheduling.CompositePodGroup)
	newCPG.Status = oldCPG.Status
	dropDisabledTopologyChildPlacementFields(&newCPG.Spec, &oldCPG.Spec)
}

// dropDisabledTopologyChildPlacementFields removes child placement settings when the
// TopologyChildPlacement feature gate is disabled and the old object did not use them.
// A Children constraint is removed as a whole: clearing only scope would turn it into a
// Self constraint and co-locate all children in one domain, the opposite of what was asked.
func dropDisabledTopologyChildPlacementFields(spec, oldSpec *scheduling.CompositePodGroupSpec) {
	if utilfeature.DefaultFeatureGate.Enabled(features.TopologyChildPlacement) || topologyChildPlacementInUse(oldSpec) {
		return
	}
	if spec.SchedulingConstraints == nil {
		return
	}
	kept := spec.SchedulingConstraints.Topology[:0]
	for _, c := range spec.SchedulingConstraints.Topology {
		if c.Scope != nil && *c.Scope != scheduling.TopologyConstraintScopeSelf {
			continue
		}
		c.Scope = nil
		c.MaxGroupsPerDomain = nil
		c.MaxPodsPerDomain = nil
		c.GroupSelector = nil
		kept = append(kept, c)
	}
	spec.SchedulingConstraints.Topology = kept
}

func topologyChildPlacementInUse(spec *scheduling.CompositePodGroupSpec) bool {
	if spec == nil || spec.SchedulingConstraints == nil {
		return false
	}
	for _, c := range spec.SchedulingConstraints.Topology {
		if c.Scope != nil || c.MaxGroupsPerDomain != nil || c.MaxPodsPerDomain != nil || c.GroupSelector != nil {
			return true
		}
	}
	return false
}

func (*compositePodGroupStrategy) ValidateUpdate(ctx context.Context, obj, old runtime.Object) field.ErrorList {
	newCPG := obj.(*scheduling.CompositePodGroup)
	oldCPG := old.(*scheduling.CompositePodGroup)
	return validation.ValidateCompositePodGroupUpdate(newCPG, oldCPG)
}

func (*compositePodGroupStrategy) WarningsOnUpdate(ctx context.Context, obj, old runtime.Object) []string {
	return nil
}

func (*compositePodGroupStrategy) AllowUnconditionalUpdate(ctx context.Context) bool {
	return false
}

type compositePodGroupStatusStrategy struct {
	*compositePodGroupStrategy
}

func NewStatusStrategy(strategy *compositePodGroupStrategy) *compositePodGroupStatusStrategy {
	return &compositePodGroupStatusStrategy{strategy}
}

func (*compositePodGroupStatusStrategy) GetResetFields() map[fieldpath.APIVersion]*fieldpath.Set {
	fields := map[fieldpath.APIVersion]*fieldpath.Set{
		"scheduling.k8s.io/v1beta1": fieldpath.NewSet(
			fieldpath.MakePathOrDie("metadata"),
			fieldpath.MakePathOrDie("spec"),
		),
		"scheduling.k8s.io/v1alpha3": fieldpath.NewSet(
			fieldpath.MakePathOrDie("metadata"),
			fieldpath.MakePathOrDie("spec"),
		),
	}
	return fields
}

func (*compositePodGroupStatusStrategy) PrepareForUpdate(ctx context.Context, obj, old runtime.Object) {
	newCPG := obj.(*scheduling.CompositePodGroup)
	oldCPG := old.(*scheduling.CompositePodGroup)
	newCPG.Spec = oldCPG.Spec
	metav1.ResetObjectMetaForStatus(&newCPG.ObjectMeta, &oldCPG.ObjectMeta)
}

func (r *compositePodGroupStatusStrategy) ValidateUpdate(ctx context.Context, obj, old runtime.Object) field.ErrorList {
	newCPG := obj.(*scheduling.CompositePodGroup)
	oldCPG := old.(*scheduling.CompositePodGroup)
	return validation.ValidateCompositePodGroupStatusUpdate(newCPG, oldCPG)
}

func (*compositePodGroupStatusStrategy) WarningsOnUpdate(ctx context.Context, obj, old runtime.Object) []string {
	return nil
}
