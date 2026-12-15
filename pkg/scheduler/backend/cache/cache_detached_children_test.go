/*
Copyright 2015 The Kubernetes Authors.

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

package cache

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/klog/v2"
	"k8s.io/klog/v2/ktesting"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/features"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
)

func detachedChildrenOf(cache *cacheImpl) map[fwk.EntityKey]sets.Set[fwk.EntityKey] {
	got := make(map[fwk.EntityKey]sets.Set[fwk.EntityKey])
	for key, cpgs := range cache.compositePodGroupStates {
		if len(cpgs.detachedChildren) > 0 {
			got[key] = cpgs.detachedChildren
		}
	}
	return got
}

func TestCache_DetachedChildren(t *testing.T) {
	const ns = "ns1"
	parent := st.MakeCompositePodGroup().Name("parent").Namespace(ns).Obj()
	mid := st.MakeCompositePodGroup().Name("mid").Namespace(ns).ParentCompositePodGroup("parent").Obj()
	child := st.MakePodGroup().Name("child").Namespace(ns).UID("child").ParentCompositePodGroup("parent").Obj()
	leaf := st.MakePodGroup().Name("leaf").Namespace(ns).UID("leaf").ParentCompositePodGroup("mid").Obj()

	parentKey := fwk.CompositePodGroupKey(ns, "parent")
	midKey := fwk.CompositePodGroupKey(ns, "mid")
	childKey := fwk.PodGroupKey(ns, "child")
	leafKey := fwk.PodGroupKey(ns, "leaf")

	podOf := func(name, group string) *v1.Pod {
		return st.MakePod().Name(name).UID(name).Namespace(ns).Node("n1").PodGroupName(group).Obj()
	}
	type detached = map[fwk.EntityKey]sets.Set[fwk.EntityKey]

	tests := []struct {
		name   string
		gateOn bool
		run    func(t *testing.T, logger klog.Logger, cache *cacheImpl)
	}{
		{
			name:   "deleted child with a pod stays detached until its last pod is removed",
			gateOn: true,
			run: func(t *testing.T, logger klog.Logger, cache *cacheImpl) {
				cache.AddGenericPodGroup(fwk.NewGenericCompositePodGroup(parent))
				cache.AddGenericPodGroup(fwk.NewGenericPodGroup(child))
				pod := podOf("child-0", "child")
				if err := cache.AddPod(logger, pod); err != nil {
					t.Fatal(err)
				}

				cache.RemoveGenericPodGroup(logger, fwk.NewGenericPodGroup(child))
				if diff := cmp.Diff(detached{parentKey: sets.New(childKey)}, detachedChildrenOf(cache)); diff != "" {
					t.Errorf("after deleting the child (-want,+got):\n%s", diff)
				}
				if got := cache.compositePodGroupStates[parentKey].children; got.Len() != 0 {
					t.Errorf("deleted child must leave GetChildren, got %v", got)
				}

				// The parent object goes away too. Its state stays while the detached child has pods.
				cache.RemoveGenericPodGroup(logger, fwk.NewGenericCompositePodGroup(parent))
				if _, exists := cache.compositePodGroupStates[parentKey]; !exists {
					t.Fatalf("parent state must stay while a detached child has pods")
				}

				if err := cache.RemovePod(logger, pod); err != nil {
					t.Fatal(err)
				}
				if len(cache.compositePodGroupStates) != 0 || len(cache.podGroupStates) != 0 || len(cache.detachedParents) != 0 {
					t.Errorf("state leaked: composite=%d podGroups=%d detachedParents=%d",
						len(cache.compositePodGroupStates), len(cache.podGroupStates), len(cache.detachedParents))
				}
			},
		},
		{
			name:   "deleted child without pods is not detached",
			gateOn: true,
			run: func(t *testing.T, logger klog.Logger, cache *cacheImpl) {
				cache.AddGenericPodGroup(fwk.NewGenericCompositePodGroup(parent))
				cache.AddGenericPodGroup(fwk.NewGenericPodGroup(child))
				cache.RemoveGenericPodGroup(logger, fwk.NewGenericPodGroup(child))
				if diff := cmp.Diff(detached{}, detachedChildrenOf(cache)); diff != "" {
					t.Errorf("(-want,+got):\n%s", diff)
				}
				if len(cache.detachedParents) != 0 {
					t.Errorf("detachedParents leaked: %v", cache.detachedParents)
				}
			},
		},
		{
			name:   "child recreated under the same name is a regular child again",
			gateOn: true,
			run: func(t *testing.T, logger klog.Logger, cache *cacheImpl) {
				cache.AddGenericPodGroup(fwk.NewGenericCompositePodGroup(parent))
				cache.AddGenericPodGroup(fwk.NewGenericPodGroup(child))
				if err := cache.AddPod(logger, podOf("child-0", "child")); err != nil {
					t.Fatal(err)
				}
				cache.RemoveGenericPodGroup(logger, fwk.NewGenericPodGroup(child))
				cache.AddGenericPodGroup(fwk.NewGenericPodGroup(child))

				if diff := cmp.Diff(detached{}, detachedChildrenOf(cache)); diff != "" {
					t.Errorf("(-want,+got):\n%s", diff)
				}
				if got := cache.compositePodGroupStates[parentKey].children; !got.Equal(sets.New(childKey)) {
					t.Errorf("children = %v, want %v", got, sets.New(childKey))
				}
			},
		},
		{
			name:   "deleted composite child stays detached while its leaf has pods",
			gateOn: true,
			run: func(t *testing.T, logger klog.Logger, cache *cacheImpl) {
				cache.AddGenericPodGroup(fwk.NewGenericCompositePodGroup(parent))
				cache.AddGenericPodGroup(fwk.NewGenericCompositePodGroup(mid))
				cache.AddGenericPodGroup(fwk.NewGenericPodGroup(leaf))
				pod := podOf("leaf-0", "leaf")
				if err := cache.AddPod(logger, pod); err != nil {
					t.Fatal(err)
				}

				// Deletion order of a controller tearing down a subtree is not guaranteed. Parent first here.
				cache.RemoveGenericPodGroup(logger, fwk.NewGenericCompositePodGroup(mid))
				cache.RemoveGenericPodGroup(logger, fwk.NewGenericPodGroup(leaf))
				want := detached{parentKey: sets.New(midKey), midKey: sets.New(leafKey)}
				if diff := cmp.Diff(want, detachedChildrenOf(cache)); diff != "" {
					t.Errorf("after deleting the subtree (-want,+got):\n%s", diff)
				}

				if err := cache.RemovePod(logger, pod); err != nil {
					t.Fatal(err)
				}
				if diff := cmp.Diff(detached{}, detachedChildrenOf(cache)); diff != "" {
					t.Errorf("after the last pod (-want,+got):\n%s", diff)
				}
				if _, exists := cache.compositePodGroupStates[midKey]; exists {
					t.Errorf("mid state must be removed with its last detached child")
				}
				if _, exists := cache.compositePodGroupStates[parentKey]; !exists {
					t.Errorf("parent state must stay, its API object still exists")
				}
				if len(cache.detachedParents) != 0 {
					t.Errorf("detachedParents leaked: %v", cache.detachedParents)
				}
			},
		},
		{
			name:   "gate off: nothing is detached",
			gateOn: false,
			run: func(t *testing.T, logger klog.Logger, cache *cacheImpl) {
				cache.AddGenericPodGroup(fwk.NewGenericCompositePodGroup(parent))
				cache.AddGenericPodGroup(fwk.NewGenericPodGroup(child))
				pod := podOf("child-0", "child")
				if err := cache.AddPod(logger, pod); err != nil {
					t.Fatal(err)
				}
				cache.RemoveGenericPodGroup(logger, fwk.NewGenericPodGroup(child))
				if diff := cmp.Diff(detached{}, detachedChildrenOf(cache)); diff != "" {
					t.Errorf("(-want,+got):\n%s", diff)
				}
				if err := cache.RemovePod(logger, pod); err != nil {
					t.Fatal(err)
				}
				if len(cache.podGroupStates) != 0 || len(cache.detachedParents) != 0 {
					t.Errorf("state leaked: podGroups=%d detachedParents=%d", len(cache.podGroupStates), len(cache.detachedParents))
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
				features.GenericWorkload:                 true,
				features.TopologyAwareWorkloadScheduling: true,
				features.CompositePodGroup:               true,
				features.PodGroupTopologyDistribution:    tt.gateOn,
			})
			logger, ctx := ktesting.NewTestContext(t)
			cache := newCache(ctx, time.Second, nil, true, true)
			cache.AddNode(logger, st.MakeNode().Name("n1").Obj())
			tt.run(t, logger, cache)
		})
	}
}

func TestCache_UnobservedPodGroups(t *testing.T) {
	const ns = "ns1"
	key := fwk.PodGroupKey(ns, "pg")
	pg := st.MakePodGroup().Name("pg").Namespace(ns).UID("pg").Obj()
	pod := st.MakePod().Name("pg-0").UID("pg-0").Namespace(ns).Node("n1").PodGroupName("pg").Obj()

	tests := []struct {
		name   string
		gateOn bool
		run    func(t *testing.T, logger klog.Logger, cache *cacheImpl)
		want   sets.Set[fwk.EntityKey]
	}{
		{
			name:   "pod of a group whose object was never seen",
			gateOn: true,
			run: func(t *testing.T, logger klog.Logger, cache *cacheImpl) {
				if err := cache.AddPod(logger, pod); err != nil {
					t.Fatal(err)
				}
			},
			want: sets.New(key),
		},
		{
			name:   "object arrives after the pod",
			gateOn: true,
			run: func(t *testing.T, logger klog.Logger, cache *cacheImpl) {
				if err := cache.AddPod(logger, pod); err != nil {
					t.Fatal(err)
				}
				cache.AddGenericPodGroup(fwk.NewGenericPodGroup(pg))
			},
			want: sets.New[fwk.EntityKey](),
		},
		{
			name:   "object seen and then deleted while the pod runs",
			gateOn: true,
			run: func(t *testing.T, logger klog.Logger, cache *cacheImpl) {
				cache.AddGenericPodGroup(fwk.NewGenericPodGroup(pg))
				if err := cache.AddPod(logger, pod); err != nil {
					t.Fatal(err)
				}
				cache.RemoveGenericPodGroup(logger, fwk.NewGenericPodGroup(pg))
			},
			want: sets.New[fwk.EntityKey](),
		},
		{
			name:   "last pod of an unobserved group is removed",
			gateOn: true,
			run: func(t *testing.T, logger klog.Logger, cache *cacheImpl) {
				if err := cache.AddPod(logger, pod); err != nil {
					t.Fatal(err)
				}
				if err := cache.RemovePod(logger, pod); err != nil {
					t.Fatal(err)
				}
			},
			want: sets.New[fwk.EntityKey](),
		},
		{
			name:   "gate off: nothing is tracked",
			gateOn: false,
			run: func(t *testing.T, logger klog.Logger, cache *cacheImpl) {
				if err := cache.AddPod(logger, pod); err != nil {
					t.Fatal(err)
				}
			},
			want: sets.New[fwk.EntityKey](),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
				features.GenericWorkload:                 true,
				features.TopologyAwareWorkloadScheduling: true,
				features.CompositePodGroup:               true,
				features.PodGroupTopologyDistribution:    tt.gateOn,
			})
			logger, ctx := ktesting.NewTestContext(t)
			cache := newCache(ctx, time.Second, nil, true, true)
			cache.AddNode(logger, st.MakeNode().Name("n1").Obj())
			tt.run(t, logger, cache)
			if diff := cmp.Diff(tt.want, cache.unobservedPodGroups); diff != "" {
				t.Errorf("unobserved pod groups (-want,+got):\n%s", diff)
			}
			if got := len(cache.PodGroupStates().ListUnobserved(ns)); got != tt.want.Len() {
				t.Errorf("ListUnobserved returned %d states, want %d", got, tt.want.Len())
			}
			snapshot := NewEmptySnapshot()
			if err := cache.UpdateSnapshot(logger, snapshot); err != nil {
				t.Fatal(err)
			}
			if got := len(snapshot.PodGroupStates().ListUnobserved(ns)); got != tt.want.Len() {
				t.Errorf("snapshot ListUnobserved returned %d states, want %d", got, tt.want.Len())
			}
		})
	}
}

func TestCache_PodGroupsWithoutObject(t *testing.T) {
	const ns = "ns1"
	featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
		features.GenericWorkload:                 true,
		features.TopologyAwareWorkloadScheduling: true,
		features.CompositePodGroup:               true,
		features.PodGroupTopologyDistribution:    true,
	})
	logger, ctx := ktesting.NewTestContext(t)
	cache := newCache(ctx, time.Second, nil, true, true)
	cache.AddNode(logger, st.MakeNode().Name("n1").Obj())

	podGroup := func(name string) *fwk.GenericPodGroup {
		return fwk.NewGenericPodGroup(st.MakePodGroup().Name(name).Namespace(ns).UID(types.UID(name)).Obj())
	}
	child := fwk.NewGenericPodGroup(st.MakePodGroup().Name("child").Namespace(ns).UID("child").ParentCompositePodGroup("parent").Obj())
	addPod := func(namespace, group string) *v1.Pod {
		t.Helper()
		name := group + "-0"
		pod := st.MakePod().Name(name).UID(namespace + "/" + name).Namespace(namespace).Node("n1").PodGroupName(group).Obj()
		if err := cache.AddPod(logger, pod); err != nil {
			t.Fatal(err)
		}
		return pod
	}
	// check compares the cache and a snapshot taken from it with the expected group names.
	check := func(step, namespace string, want ...string) {
		t.Helper()
		snapshot := NewEmptySnapshot()
		if err := cache.UpdateSnapshot(logger, snapshot); err != nil {
			t.Fatal(err)
		}
		wantKeys := sets.New[fwk.EntityKey]()
		for _, name := range want {
			wantKeys.Insert(fwk.PodGroupKey(namespace, name))
		}
		for source, lister := range map[string]fwk.PodGroupStateLister{"cache": cache.PodGroupStates(), "snapshot": snapshot.PodGroupStates()} {
			got := lister.ListWithoutObject(namespace)
			if diff := cmp.Diff(wantKeys, sets.New(got...)); diff != "" || len(got) != wantKeys.Len() {
				t.Errorf("%s, %s: ListWithoutObject(%q) = %v (-want,+got):\n%s", step, source, namespace, got, diff)
			}
		}
	}

	cache.AddGenericPodGroup(fwk.NewGenericCompositePodGroup(st.MakeCompositePodGroup().Name("parent").Namespace(ns).Obj()))
	for _, gpg := range []*fwk.GenericPodGroup{podGroup("kept"), podGroup("deleted"), podGroup("no-pods"), child} {
		cache.AddGenericPodGroup(gpg)
	}
	addPod(ns, "kept")
	deletedPod := addPod(ns, "deleted")
	childPod := addPod(ns, "child")
	addPod(ns, "never-seen")
	addPod("ns2", "elsewhere")
	check("groups with an object are not listed", ns, "never-seen")
	check("namespaces are separate", "ns2", "elsewhere")
	check("namespace without groups", "ns3")

	cache.RemoveGenericPodGroup(logger, podGroup("deleted"))
	cache.RemoveGenericPodGroup(logger, podGroup("no-pods"))
	cache.RemoveGenericPodGroup(logger, child)
	// The deleted child is also a detached child of its parent. Callers that walk both must count it once.
	check("deleted groups stay while they have pods", ns, "never-seen", "deleted", "child")
	check("another namespace is not affected", "ns2", "elsewhere")

	cache.AddGenericPodGroup(podGroup("never-seen"))
	check("object arrives after the pod", ns, "deleted", "child")

	if err := cache.RemovePod(logger, deletedPod); err != nil {
		t.Fatal(err)
	}
	check("last pod of a deleted group is removed", ns, "child")

	cache.AddGenericPodGroup(child)
	check("group recreated under the same name", ns)

	cache.RemoveGenericPodGroup(logger, child)
	if err := cache.RemovePod(logger, childPod); err != nil {
		t.Fatal(err)
	}
	check("last pod of a deleted child is removed", ns)
}
