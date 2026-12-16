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

func applyPodGroup(t *testing.T, name string, topologySpread ...schedulingv1beta1.PodGroupTopologySpreadConstraint) []byte {
	t.Helper()
	pg := st.MakePodGroup().Name(name).WorkloadRef("wl", "t").BasicPolicy().Obj()
	pg.TypeMeta = metav1.TypeMeta{APIVersion: schedulingv1beta1.SchemeGroupVersion.String(), Kind: "PodGroup"}
	pg.Spec.SchedulingConstraints = &schedulingv1beta1.PodGroupSchedulingConstraints{TopologySpread: topologySpread}
	data, err := json.Marshal(pg)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// The topologySpread list is atomic and its entries are unique by type. This checks what that
// means for server-side apply and for the entry count.
func TestTopologySpreadServerSideApply(t *testing.T) {
	featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
		features.GenericWorkload:                 true,
		features.TopologyAwareWorkloadScheduling: true,
		features.CompositePodGroup:               true,
		features.PodGroupTopologySpread:          true,
	})
	tCtx := testutils.InitTestAPIServer(t, "topology-spread-apply", nil)
	client := tCtx.Client().SchedulingV1beta1().PodGroups(tCtx.Namespace())
	apply := func(name, manager string, force bool, topologySpread ...schedulingv1beta1.PodGroupTopologySpreadConstraint) (*schedulingv1beta1.PodGroup, error) {
		return client.Patch(tCtx, name, types.ApplyPatchType, applyPodGroup(t, name, topologySpread...), metav1.PatchOptions{FieldManager: manager, Force: ptr.To(force)})
	}
	pods := func(maxPods int32) schedulingv1beta1.PodGroupTopologySpreadConstraint {
		return schedulingv1beta1.PodGroupTopologySpreadConstraint{Type: schedulingv1beta1.PodGroupTopologySpreadPods, Key: "rack", MaxPodsPerDomain: ptr.To(maxPods)}
	}
	peers := schedulingv1beta1.PodGroupTopologySpreadConstraint{
		Type: schedulingv1beta1.PodGroupTopologySpreadPeerGroups, Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1), GroupSelector: &metav1.LabelSelector{},
	}
	child := schedulingv1beta1.PodGroupTopologySpreadConstraint{Type: schedulingv1beta1.PodGroupTopologySpreadChildGroups, Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1)}
	// owners returns the managers that own the topologySpread list.
	owners := func(pg *schedulingv1beta1.PodGroup) []string {
		var managers []string
		for _, mf := range pg.ManagedFields {
			if mf.FieldsV1 == nil {
				continue
			}
			raw := mf.FieldsV1.GetRawString()
			if strings.Contains(raw, `k:{\"type\"`) {
				t.Errorf("manager %s owns a single entry of the atomic list: %s", mf.Manager, raw)
			}
			if strings.Contains(raw, `"f:topologySpread"`) {
				managers = append(managers, mf.Manager)
			}
		}
		return managers
	}

	t.Run("the list is owned as a whole", func(t *testing.T) {
		pg, err := apply("owned", "a", false, pods(1), peers)
		if err != nil {
			t.Fatal(err)
		}
		if len(pg.Spec.SchedulingConstraints.TopologySpread) != 2 || pg.Spec.SchedulingConstraints.TopologySpread[1].GroupSelector == nil {
			t.Fatalf("unexpected topologySpread: %+v", pg.Spec.SchedulingConstraints.TopologySpread)
		}
		if got := owners(pg); len(got) != 1 || got[0] != "a" {
			t.Errorf("expected the list to be owned by a, got %v", got)
		}

		// A second manager that applies the same list shares it.
		pg, err = apply("owned", "b", false, pods(1), peers)
		if err != nil {
			t.Fatal(err)
		}
		if got := owners(pg); len(got) != 2 {
			t.Errorf("expected the list to be owned by a and b, got %v", got)
		}

		// A third manager that applies one of the two entries would replace the list.
		if _, err := apply("owned", "c", false, pods(1)); !apierrors.IsConflict(err) {
			t.Errorf("expected a conflict, got %v", err)
		}
		// A different value in an entry is a conflict too.
		if _, err := apply("owned", "c", false, pods(2), peers); !apierrors.IsConflict(err) {
			t.Errorf("expected a conflict, got %v", err)
		}
		// schedulingConstraints is immutable, so forcing the change is rejected.
		if _, err := apply("owned", "c", true, pods(2), peers); !apierrors.IsInvalid(err) {
			t.Errorf("expected an invalid error, got %v", err)
		}
	})

	t.Run("a second manager cannot add an entry after creation", func(t *testing.T) {
		if _, err := apply("add", "a", false, pods(1)); err != nil {
			t.Fatal(err)
		}
		// The list of b would replace the list of a. Entries are not merged.
		if _, err := apply("add", "b", false, peers); !apierrors.IsConflict(err) {
			t.Fatalf("expected a conflict, got %v", err)
		}
		pg, err := client.Get(tCtx, "add", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if got := pg.Spec.SchedulingConstraints.TopologySpread; len(got) != 1 || got[0].Type != schedulingv1beta1.PodGroupTopologySpreadPods {
			t.Errorf("expected the list of a to stay, got %+v", got)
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
		// The first apply creates the object. The managers with the same list share it.
		// The others would replace the list and get a conflict.
		if len(pg.Spec.SchedulingConstraints.TopologySpread) != 1 {
			t.Fatalf("expected one entry, got %+v", pg.Spec.SchedulingConstraints.TopologySpread)
		}
		winner := pg.Spec.SchedulingConstraints.TopologySpread[0].Type
		for i, err := range errs {
			sameList := (i%2 == 0) == (winner == schedulingv1beta1.PodGroupTopologySpreadPods)
			switch {
			case sameList && err != nil:
				t.Errorf("manager %d: expected no error, got %v", i, err)
			case !sameList && !apierrors.IsConflict(err):
				t.Errorf("manager %d: expected a conflict, got %v", i, err)
			}
		}
		if got := owners(pg); len(got) != managers/2 {
			t.Errorf("expected %d owners of the list, got %v", managers/2, got)
		}
	})

	t.Run("entry count and types", func(t *testing.T) {
		tests := map[string]struct {
			topologySpread []schedulingv1beta1.PodGroupTopologySpreadConstraint
			wantErr        string
		}{
			"two entries of different types": {
				topologySpread: []schedulingv1beta1.PodGroupTopologySpreadConstraint{pods(1), peers},
			},
			// Three types exist and a PodGroup accepts two of them.
			"three entries": {
				topologySpread: []schedulingv1beta1.PodGroupTopologySpreadConstraint{pods(1), peers, child},
				wantErr:        "Too many",
			},
			"repeated type": {
				topologySpread: []schedulingv1beta1.PodGroupTopologySpreadConstraint{pods(1), pods(2)},
				wantErr:        "uplicate",
			},
			"missing type": {
				topologySpread: []schedulingv1beta1.PodGroupTopologySpreadConstraint{{Key: "rack", MaxPodsPerDomain: ptr.To[int32](1)}},
				wantErr:        "Required value",
			},
			"unknown type": {
				topologySpread: []schedulingv1beta1.PodGroupTopologySpreadConstraint{{Type: "Racks", Key: "rack", MaxPodsPerDomain: ptr.To[int32](1)}},
				wantErr:        "Unsupported value",
			},
			"type a PodGroup does not accept": {
				topologySpread: []schedulingv1beta1.PodGroupTopologySpreadConstraint{child},
				wantErr:        "Unsupported value",
			},
		}
		i := 0
		for name, tc := range tests {
			i++
			t.Run(name, func(t *testing.T) {
				_, err := apply(fmt.Sprintf("count-%d", i), "a", false, tc.topologySpread...)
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
func TestTopologySpreadTypeValidationWithoutDeclarativeValidationBeta(t *testing.T) {
	for _, beta := range []bool{true, false} {
		t.Run(fmt.Sprintf("DeclarativeValidationBeta=%v", beta), func(t *testing.T) {
			featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
				features.GenericWorkload:                  true,
				features.TopologyAwareWorkloadScheduling:  true,
				features.CompositePodGroup:                true,
				features.PodGroupTopologySpread:           true,
				genericfeatures.DeclarativeValidationBeta: beta,
			})
			tCtx := testutils.InitTestAPIServer(t, "topology-spread-dv", nil)
			one := ptr.To[int32](1)
			tests := map[string]struct {
				podGroup, composite []schedulingv1beta1.PodGroupTopologySpreadConstraint
				wantErr             string
			}{
				"missing type": {
					podGroup:  []schedulingv1beta1.PodGroupTopologySpreadConstraint{{Key: "rack", MaxPodsPerDomain: one}},
					composite: []schedulingv1beta1.PodGroupTopologySpreadConstraint{{Key: "rack", MaxGroupsPerDomain: one}},
					wantErr:   "Required value",
				},
				"unknown type": {
					podGroup:  []schedulingv1beta1.PodGroupTopologySpreadConstraint{{Type: "Racks", Key: "rack", MaxPodsPerDomain: one}},
					composite: []schedulingv1beta1.PodGroupTopologySpreadConstraint{{Type: "Racks", Key: "rack", MaxGroupsPerDomain: one}},
					wantErr:   "Unsupported value",
				},
				"repeated type": {
					podGroup: []schedulingv1beta1.PodGroupTopologySpreadConstraint{
						{Type: schedulingv1beta1.PodGroupTopologySpreadPods, Key: "rack", MaxPodsPerDomain: one},
						{Type: schedulingv1beta1.PodGroupTopologySpreadPods, Key: "zone", MaxPodsPerDomain: one},
					},
					composite: []schedulingv1beta1.PodGroupTopologySpreadConstraint{
						{Type: schedulingv1beta1.PodGroupTopologySpreadChildGroups, Key: "rack", MaxGroupsPerDomain: one},
						{Type: schedulingv1beta1.PodGroupTopologySpreadChildGroups, Key: "zone", MaxGroupsPerDomain: one},
					},
					wantErr: "Duplicate value",
				},
			}
			i := 0
			for name, tc := range tests {
				i++
				t.Run(name, func(t *testing.T) {
					pg := st.MakePodGroup().Name(fmt.Sprintf("pg-%d", i)).Namespace(tCtx.Namespace()).WorkloadRef("wl", "t").BasicPolicy().Obj()
					pg.Spec.SchedulingConstraints = &schedulingv1beta1.PodGroupSchedulingConstraints{TopologySpread: tc.podGroup}
					_, err := tCtx.Client().SchedulingV1beta1().PodGroups(tCtx.Namespace()).Create(tCtx, pg, metav1.CreateOptions{})
					if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), tc.wantErr) {
						t.Errorf("PodGroup: expected an invalid error with %q, got %v", tc.wantErr, err)
					}
					cpg := st.MakeCompositePodGroup().Name(fmt.Sprintf("cpg-%d", i)).Namespace(tCtx.Namespace()).WorkloadRef("wl", "t").BasicPolicy().Obj()
					cpg.Spec.SchedulingConstraints = &schedulingv1beta1.CompositePodGroupSchedulingConstraints{TopologySpread: tc.composite}
					_, err = tCtx.Client().SchedulingV1beta1().CompositePodGroups(tCtx.Namespace()).Create(tCtx, cpg, metav1.CreateOptions{})
					if !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), tc.wantErr) {
						t.Errorf("CompositePodGroup: expected an invalid error with %q, got %v", tc.wantErr, err)
					}
				})
			}
		})
	}
}
