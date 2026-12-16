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
	"context"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	v1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/api/legacyscheme"
	_ "k8s.io/kubernetes/pkg/apis/scheduling/install"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/scheduler"
	integrationframework "k8s.io/kubernetes/test/integration/framework"
	schedulerutils "k8s.io/kubernetes/test/integration/scheduler"
	stepsframework "k8s.io/kubernetes/test/integration/scheduler/podgroup/stepsframework"
)

// unknownTopologySpreadType is a type this release does not have.
const unknownTopologySpreadType schedulingv1beta1.PodGroupTopologySpreadType = "Racks"

// storeUnknownTopologySpreadType changes the type of the first topology spread constraint of a
// stored PodGroup or CompositePodGroup. The API server rejects a type it does not know, so
// the object is rewritten in etcd, as an API server of a later release could have stored it.
func storeUnknownTopologySpreadType(t *testing.T, ctx context.Context, resource, namespace, name string) {
	t.Helper()
	client, err := clientv3.New(clientv3.Config{Endpoints: []string{integrationframework.GetEtcdURL()}})
	if err != nil {
		t.Fatalf("creating etcd client: %v", err)
	}
	defer func() { _ = client.Close() }()

	// The storage prefix of the test API server is random.
	suffix := "/" + resource + "/" + namespace + "/" + name
	keys, err := client.Get(ctx, "/", clientv3.WithPrefix(), clientv3.WithKeysOnly())
	if err != nil {
		t.Fatalf("listing etcd keys: %v", err)
	}
	var key string
	for _, kv := range keys.Kvs {
		if strings.HasSuffix(string(kv.Key), suffix) {
			key = string(kv.Key)
			break
		}
	}
	if key == "" {
		t.Fatalf("no etcd key ends in %s", suffix)
	}
	stored, err := client.Get(ctx, key)
	if err != nil || len(stored.Kvs) != 1 {
		t.Fatalf("reading %s: %v", key, err)
	}
	obj, _, err := legacyscheme.Codecs.UniversalDeserializer().Decode(stored.Kvs[0].Value, nil, nil)
	if err != nil {
		t.Fatalf("decoding %s: %v", key, err)
	}
	switch o := obj.(type) {
	case *schedulingv1beta1.PodGroup:
		o.Spec.SchedulingConstraints.TopologySpread[0].Type = unknownTopologySpreadType
	case *schedulingv1beta1.CompositePodGroup:
		o.Spec.SchedulingConstraints.TopologySpread[0].Type = unknownTopologySpreadType
	default:
		t.Fatalf("unexpected stored object %T", obj)
	}
	info, ok := runtime.SerializerInfoForMediaType(legacyscheme.Codecs.SupportedMediaTypes(), runtime.ContentTypeProtobuf)
	if !ok {
		t.Fatal("no protobuf serializer")
	}
	data, err := runtime.Encode(legacyscheme.Codecs.EncoderForVersion(info.Serializer, schedulingv1beta1.SchemeGroupVersion), obj)
	if err != nil {
		t.Fatalf("encoding %s: %v", key, err)
	}
	if _, err := client.Put(ctx, key, string(data)); err != nil {
		t.Fatalf("writing %s: %v", key, err)
	}
}

// TestUnknownTopologySpreadTypeIsNotScheduled checks that a group is not scheduled while it,
// or its parent, has a topology spread constraint of a type the scheduler does not know, and
// that it is scheduled once that object is replaced by one the scheduler can enforce.
func TestUnknownTopologySpreadTypeIsNotScheduled(t *testing.T) {
	tests := []struct {
		name string
		// podGroup is created with a pod limit that is then stored with an unknown type.
		podGroup *schedulingv1beta1.PodGroup
		// parent, if set, is created with a child limit that is stored with an unknown type instead.
		parent *schedulingv1beta1.CompositePodGroup
	}{
		{name: "basic PodGroup", podGroup: withTopologySpread(rootBasic("g", ""), podLimit("rack", 1))},
		{name: "gang PodGroup", podGroup: withTopologySpread(rootGang("g", "", 1), podLimit("rack", 1))},
		{
			name:     "parent CompositePodGroup",
			podGroup: makeGangPodGroupWithParent("g", "parent", "", 1),
			parent:   withChildrenConstraint(makeBasicCompositePodGroup("parent", "", ""), "rack", 1),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
				features.CompositePodGroup:               true,
				features.GenericWorkload:                 true,
				features.TopologyAwareWorkloadScheduling: true,
				features.PodGroupTopologySpread:          true,
			})
			testCtx := schedulerutils.InitTestSchedulerWithNS(t, "pg-unknown-type",
				scheduler.WithPodInitialBackoffSeconds(1),
				scheduler.WithPodMaxBackoffSeconds(2),
			)
			ns := testCtx.Namespace()

			steps := []stepsframework.Step{
				{Name: "Create rack-1 with 4 CPU", CreateNodes: []*v1.Node{makeNodeWithCPU("node-r1", "rack-1", "zone-1", "4")}},
			}
			if tt.parent != nil {
				steps = append(steps, stepsframework.Step{Name: "Create the parent", CreateCompositePodGroup: tt.parent.DeepCopy()})
			}
			steps = append(steps, stepsframework.Step{Name: "Create the group", CreatePodGroup: tt.podGroup.DeepCopy()})
			if err := stepsframework.RunSteps(testCtx, t, ns, steps); err != nil {
				t.Fatal(err)
			}

			// seenType returns the type of the constraint as the scheduler has it.
			var seenType func() schedulingv1beta1.PodGroupTopologySpreadType
			if tt.parent != nil {
				storeUnknownTopologySpreadType(t, testCtx, "compositepodgroups", ns, "parent")
				seenType = func() schedulingv1beta1.PodGroupTopologySpreadType {
					cpg, err := testCtx.Scheduler.Cache.CompositePodGroups().Get(ns, "parent")
					if err != nil || cpg.Spec.SchedulingConstraints == nil || len(cpg.Spec.SchedulingConstraints.TopologySpread) == 0 {
						return ""
					}
					return cpg.Spec.SchedulingConstraints.TopologySpread[0].Type
				}
			} else {
				storeUnknownTopologySpreadType(t, testCtx, "podgroups", ns, "g")
				seenType = func() schedulingv1beta1.PodGroupTopologySpreadType {
					pg, err := testCtx.Scheduler.Cache.PodGroups().Get(ns, "g")
					if err != nil || pg.Spec.SchedulingConstraints == nil || len(pg.Spec.SchedulingConstraints.TopologySpread) == 0 {
						return ""
					}
					return pg.Spec.SchedulingConstraints.TopologySpread[0].Type
				}
			}
			waitForType := func(want schedulingv1beta1.PodGroupTopologySpreadType) {
				t.Helper()
				if err := wait.PollUntilContextTimeout(testCtx, 10*time.Millisecond, wait.ForeverTestTimeout, true, func(context.Context) (bool, error) {
					return seenType() == want, nil
				}); err != nil {
					t.Fatalf("waiting for the scheduler to see type %q, it has %q: %v", want, seenType(), err)
				}
			}
			waitForType(unknownTopologySpreadType)

			if err := stepsframework.RunSteps(testCtx, t, ns, []stepsframework.Step{
				{Name: "Create the pod of the group, which fits on rack-1", CreatePods: []*v1.Pod{makePod("p1", "g")}},
				{Name: "Verify the pod is not scheduled", WaitForPodsUnschedulable: []string{"p1"}},
			}); err != nil {
				t.Fatal(err)
			}
			// The group that has the constraint reports it.
			var message string
			want := `topology spread constraint of type "Racks" on PodGroup "g" cannot be enforced by this scheduler`
			if tt.parent != nil {
				want = `topology spread constraint of type "Racks" on CompositePodGroup "parent" cannot be enforced by this scheduler`
			}
			if err := wait.PollUntilContextTimeout(testCtx, 10*time.Millisecond, wait.ForeverTestTimeout, true, func(context.Context) (bool, error) {
				var conditions []metav1.Condition
				if tt.parent != nil {
					cpg, err := testCtx.Client().SchedulingV1beta1().CompositePodGroups(ns).Get(testCtx, "parent", metav1.GetOptions{})
					if err != nil {
						return false, err
					}
					conditions = cpg.Status.Conditions
				} else {
					pg, err := testCtx.Client().SchedulingV1beta1().PodGroups(ns).Get(testCtx, "g", metav1.GetOptions{})
					if err != nil {
						return false, err
					}
					conditions = pg.Status.Conditions
				}
				for _, c := range conditions {
					if c.Status == metav1.ConditionFalse && c.Reason == "Unschedulable" {
						message = c.Message
					}
				}
				return message == want, nil
			}); err != nil {
				t.Fatalf("expected a condition with message %q, got %q: %v", want, message, err)
			}

			// schedulingConstraints is immutable, so the object is replaced.
			if tt.parent != nil {
				cpgs := testCtx.Client().SchedulingV1beta1().CompositePodGroups(ns)
				if _, err := cpgs.Patch(testCtx, "parent", types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{}); err != nil {
					t.Fatalf("clearing finalizers of the parent: %v", err)
				}
				if err := cpgs.Delete(testCtx, "parent", metav1.DeleteOptions{}); err != nil {
					t.Fatalf("deleting the parent: %v", err)
				}
				waitForType("")
				if _, err := cpgs.Create(testCtx, tt.parent.DeepCopy(), metav1.CreateOptions{}); err != nil {
					t.Fatalf("creating the parent again: %v", err)
				}
				waitForType(schedulingv1beta1.PodGroupTopologySpreadChildGroups)
			} else {
				pgs := testCtx.Client().SchedulingV1beta1().PodGroups(ns)
				if _, err := pgs.Patch(testCtx, "g", types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{}); err != nil {
					t.Fatalf("clearing finalizers of the group: %v", err)
				}
				if err := pgs.Delete(testCtx, "g", metav1.DeleteOptions{}); err != nil {
					t.Fatalf("deleting the group: %v", err)
				}
				waitForType("")
				if _, err := pgs.Create(testCtx, tt.podGroup.DeepCopy(), metav1.CreateOptions{}); err != nil {
					t.Fatalf("creating the group again: %v", err)
				}
				waitForType(schedulingv1beta1.PodGroupTopologySpreadPods)
			}
			if err := stepsframework.RunSteps(testCtx, t, ns, []stepsframework.Step{
				{Name: "Verify the pod is scheduled", WaitForPodsScheduled: []string{"p1"}},
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
