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

package topologyawarescheduling

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"

	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	genericfeatures "k8s.io/apiserver/pkg/features"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/features"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
	testutils "k8s.io/kubernetes/test/integration/util"
	"k8s.io/utils/ptr"
)

func applyPodGroup(t *testing.T, name string, distribution ...schedulingv1beta1.TopologyDistributionConstraint) []byte {
	t.Helper()
	pg := st.MakePodGroup().Name(name).WorkloadRef("wl", "t").BasicPolicy().Obj()
	pg.TypeMeta = metav1.TypeMeta{APIVersion: schedulingv1beta1.SchemeGroupVersion.String(), Kind: "PodGroup"}
	pg.Spec.SchedulingConstraints = &schedulingv1beta1.PodGroupSchedulingConstraints{Distribution: distribution}
	data, err := json.Marshal(pg)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// The distribution list is a map keyed by type. This checks what that means for
// server-side apply and for the entry count.
func TestDistributionServerSideApply(t *testing.T) {
	featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
		features.GenericWorkload:                 true,
		features.TopologyAwareWorkloadScheduling: true,
		features.CompositePodGroup:               true,
		features.PodGroupTopologyDistribution:    true,
	})
	tCtx := testutils.InitTestAPIServer(t, "distribution-apply", nil)
	client := tCtx.Client().SchedulingV1beta1().PodGroups(tCtx.Namespace())
	apply := func(name, manager string, force bool, distribution ...schedulingv1beta1.TopologyDistributionConstraint) (*schedulingv1beta1.PodGroup, error) {
		return client.Patch(tCtx, name, types.ApplyPatchType, applyPodGroup(t, name, distribution...), metav1.PatchOptions{FieldManager: manager, Force: ptr.To(force)})
	}
	pods := func(maxPods int32) schedulingv1beta1.TopologyDistributionConstraint {
		return schedulingv1beta1.TopologyDistributionConstraint{Type: schedulingv1beta1.TopologyDistributionPods, Key: "rack", MaxPodsPerDomain: ptr.To(maxPods)}
	}
	peers := schedulingv1beta1.TopologyDistributionConstraint{
		Type: schedulingv1beta1.TopologyDistributionPeerGroups, Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1), GroupSelector: &metav1.LabelSelector{},
	}
	child := schedulingv1beta1.TopologyDistributionConstraint{Type: schedulingv1beta1.TopologyDistributionChildGroups, Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1)}
	// owners returns the managers that own the given entry. entry is written as it is in the
	// managed fields, where a key is a JSON string and its quotes are escaped.
	owners := func(pg *schedulingv1beta1.PodGroup, entry string) []string {
		var managers []string
		for _, mf := range pg.ManagedFields {
			if mf.FieldsV1 != nil && strings.Contains(mf.FieldsV1.GetRawString(), entry) {
				managers = append(managers, mf.Manager)
			}
		}
		return managers
	}

	t.Run("entries are owned per type", func(t *testing.T) {
		pg, err := apply("owned", "a", false, pods(1), peers)
		if err != nil {
			t.Fatal(err)
		}
		if len(pg.Spec.SchedulingConstraints.Distribution) != 2 || pg.Spec.SchedulingConstraints.Distribution[1].GroupSelector == nil {
			t.Fatalf("unexpected distribution: %+v", pg.Spec.SchedulingConstraints.Distribution)
		}
		for _, entry := range []string{`k:{\"type\":\"Pods\"}`, `k:{\"type\":\"PeerGroups\"}`} {
			if got := owners(pg, entry); len(got) != 1 || got[0] != "a" {
				t.Errorf("expected %s to be owned by a, got %v", entry, got)
			}
		}

		// A second manager that applies one of the entries with the same value shares it.
		pg, err = apply("owned", "b", false, pods(1))
		if err != nil {
			t.Fatal(err)
		}
		if got := owners(pg, `k:{\"type\":\"Pods\"}`); len(got) != 2 {
			t.Errorf("expected the Pods entry to be owned by a and b, got %v", got)
		}
		if got := owners(pg, `k:{\"type\":\"PeerGroups\"}`); len(got) != 1 || got[0] != "a" {
			t.Errorf("expected the PeerGroups entry to be owned by a, got %v", got)
		}
		if len(pg.Spec.SchedulingConstraints.Distribution) != 2 {
			t.Errorf("expected both entries to stay, got %+v", pg.Spec.SchedulingConstraints.Distribution)
		}

		// A different value in an entry that another manager owns is a conflict.
		if _, err := apply("owned", "b", false, pods(2)); !apierrors.IsConflict(err) {
			t.Errorf("expected a conflict, got %v", err)
		}
		// schedulingConstraints is immutable, so forcing the change is rejected.
		if _, err := apply("owned", "b", true, pods(2)); !apierrors.IsInvalid(err) {
			t.Errorf("expected an invalid error, got %v", err)
		}
	})

	t.Run("a second manager cannot add an entry after creation", func(t *testing.T) {
		if _, err := apply("add", "a", false, pods(1)); err != nil {
			t.Fatal(err)
		}
		// The merge keeps the entry of a and adds the entry of b. No conflict is reported.
		// schedulingConstraints is immutable, so the result is rejected.
		_, err := apply("add", "b", false, peers)
		if !apierrors.IsInvalid(err) {
			t.Fatalf("expected an invalid error, got %v", err)
		}
		if !strings.Contains(err.Error(), "spec.schedulingConstraints") {
			t.Errorf("expected an error on spec.schedulingConstraints, got %v", err)
		}
	})

	t.Run("concurrent managers creating the same PodGroup", func(t *testing.T) {
		const managers = 8
		var wg sync.WaitGroup
		errs := make([]error, managers)
		for i := range managers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				// Even managers apply the Pods entry, odd managers the PeerGroups entry.
				entry := pods(1)
				if i%2 == 1 {
					entry = peers
				}
				_, errs[i] = apply("race", fmt.Sprintf("m%d", i), false, entry)
			}()
		}
		wg.Wait()
		pg, err := client.Get(tCtx, "race", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		// The first apply creates the object. The managers with the same entry share it.
		// The others would add an entry to an immutable field and are rejected.
		if len(pg.Spec.SchedulingConstraints.Distribution) != 1 {
			t.Fatalf("expected one entry, got %+v", pg.Spec.SchedulingConstraints.Distribution)
		}
		winner := pg.Spec.SchedulingConstraints.Distribution[0].Type
		for i, err := range errs {
			sameEntry := (i%2 == 0) == (winner == schedulingv1beta1.TopologyDistributionPods)
			switch {
			case sameEntry && err != nil:
				t.Errorf("manager %d: expected no error, got %v", i, err)
			case !sameEntry && !apierrors.IsInvalid(err):
				t.Errorf("manager %d: expected an invalid error, got %v", i, err)
			}
		}
		if got := owners(pg, fmt.Sprintf(`k:{\"type\":\"%s\"}`, winner)); len(got) != managers/2 {
			t.Errorf("expected %d owners of the %s entry, got %v", managers/2, winner, got)
		}
	})

	t.Run("entry count and types", func(t *testing.T) {
		tests := map[string]struct {
			distribution []schedulingv1beta1.TopologyDistributionConstraint
			wantErr      string
		}{
			"two entries of different types": {
				distribution: []schedulingv1beta1.TopologyDistributionConstraint{pods(1), peers},
			},
			// Three types exist and a PodGroup accepts two of them.
			"three entries": {
				distribution: []schedulingv1beta1.TopologyDistributionConstraint{pods(1), peers, child},
				wantErr:      "Too many",
			},
			"repeated type": {
				distribution: []schedulingv1beta1.TopologyDistributionConstraint{pods(1), pods(2)},
				wantErr:      "uplicate",
			},
			"missing type": {
				distribution: []schedulingv1beta1.TopologyDistributionConstraint{{Key: "rack", MaxPodsPerDomain: ptr.To[int32](1)}},
				wantErr:      "Required value",
			},
			"unknown type": {
				distribution: []schedulingv1beta1.TopologyDistributionConstraint{{Type: "Racks", Key: "rack", MaxPodsPerDomain: ptr.To[int32](1)}},
				wantErr:      "Unsupported value",
			},
			"type a PodGroup does not accept": {
				distribution: []schedulingv1beta1.TopologyDistributionConstraint{child},
				wantErr:      "Unsupported value",
			},
		}
		i := 0
		for name, tc := range tests {
			i++
			t.Run(name, func(t *testing.T) {
				_, err := apply(fmt.Sprintf("count-%d", i), "a", false, tc.distribution...)
				switch {
				case tc.wantErr == "" && err != nil:
					t.Errorf("expected no error, got %v", err)
				case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
					t.Errorf("expected an error with %q, got %v", tc.wantErr, err)
				}
			})
		}
	})
}

// A missing, unknown or repeated type is only rejected by declarative validation. The tags
// have no lifecycle prefix, so the DeclarativeValidationBeta gate does not turn them off.
func TestDistributionTypeValidationWithoutDeclarativeValidationBeta(t *testing.T) {
	for _, beta := range []bool{true, false} {
		t.Run(fmt.Sprintf("DeclarativeValidationBeta=%v", beta), func(t *testing.T) {
			featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
				features.GenericWorkload:                  true,
				features.TopologyAwareWorkloadScheduling:  true,
				features.CompositePodGroup:                true,
				features.PodGroupTopologyDistribution:     true,
				genericfeatures.DeclarativeValidationBeta: beta,
			})
			tCtx := testutils.InitTestAPIServer(t, "distribution-dv", nil)
			one := ptr.To[int32](1)
			tests := map[string]struct {
				podGroup, composite []schedulingv1beta1.TopologyDistributionConstraint
				wantErr             string
			}{
				"missing type": {
					podGroup:  []schedulingv1beta1.TopologyDistributionConstraint{{Key: "rack", MaxPodsPerDomain: one}},
					composite: []schedulingv1beta1.TopologyDistributionConstraint{{Key: "rack", MaxGroupsPerDomain: one}},
					wantErr:   "Required value",
				},
				"unknown type": {
					podGroup:  []schedulingv1beta1.TopologyDistributionConstraint{{Type: "Racks", Key: "rack", MaxPodsPerDomain: one}},
					composite: []schedulingv1beta1.TopologyDistributionConstraint{{Type: "Racks", Key: "rack", MaxGroupsPerDomain: one}},
					wantErr:   "Unsupported value",
				},
				"repeated type": {
					podGroup: []schedulingv1beta1.TopologyDistributionConstraint{
						{Type: schedulingv1beta1.TopologyDistributionPods, Key: "rack", MaxPodsPerDomain: one},
						{Type: schedulingv1beta1.TopologyDistributionPods, Key: "zone", MaxPodsPerDomain: one},
					},
					composite: []schedulingv1beta1.TopologyDistributionConstraint{
						{Type: schedulingv1beta1.TopologyDistributionChildGroups, Key: "rack", MaxGroupsPerDomain: one},
						{Type: schedulingv1beta1.TopologyDistributionChildGroups, Key: "zone", MaxGroupsPerDomain: one},
					},
					wantErr: "Duplicate value",
				},
			}
			i := 0
			for name, tc := range tests {
				i++
				t.Run(name, func(t *testing.T) {
					pg := st.MakePodGroup().Name(fmt.Sprintf("pg-%d", i)).Namespace(tCtx.Namespace()).WorkloadRef("wl", "t").BasicPolicy().Obj()
					pg.Spec.SchedulingConstraints = &schedulingv1beta1.PodGroupSchedulingConstraints{Distribution: tc.podGroup}
					_, err := tCtx.Client().SchedulingV1beta1().PodGroups(tCtx.Namespace()).Create(tCtx, pg, metav1.CreateOptions{})
					if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), tc.wantErr) {
						t.Errorf("PodGroup: expected an invalid error with %q, got %v", tc.wantErr, err)
					}
					cpg := st.MakeCompositePodGroup().Name(fmt.Sprintf("cpg-%d", i)).Namespace(tCtx.Namespace()).WorkloadRef("wl", "t").BasicPolicy().Obj()
					cpg.Spec.SchedulingConstraints = &schedulingv1beta1.CompositePodGroupSchedulingConstraints{Distribution: tc.composite}
					_, err = tCtx.Client().SchedulingV1beta1().CompositePodGroups(tCtx.Namespace()).Create(tCtx, cpg, metav1.CreateOptions{})
					if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), tc.wantErr) {
						t.Errorf("CompositePodGroup: expected an invalid error with %q, got %v", tc.wantErr, err)
					}
				})
			}
		})
	}
}
