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

package cache

import (
	"sync"
	"testing"
	"time"

	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/klog/v2/ktesting"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/features"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
)

// The live lister hands out the composite pod group state after releasing the cache lock,
// so readers of the detached children run next to the event handlers that change them.
// Run with -race.
func TestCache_DetachedChildrenConcurrentRead(t *testing.T) {
	featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
		features.GenericWorkload:                 true,
		features.TopologyAwareWorkloadScheduling: true,
		features.CompositePodGroup:               true,
		features.TopologyChildPlacement:          true,
	})
	const ns = "ns1"
	logger, ctx := ktesting.NewTestContext(t)
	cache := newCache(ctx, time.Second, nil, true, true)
	cache.AddNode(logger, st.MakeNode().Name("n1").Obj())

	parent := st.MakeCompositePodGroup().Name("parent").Namespace(ns).Obj()
	child := st.MakePodGroup().Name("child").Namespace(ns).UID("child").ParentCompositePodGroup("parent").Obj()
	cache.AddGenericPodGroup(fwk.NewGenericCompositePodGroup(parent))
	cache.AddGenericPodGroup(fwk.NewGenericPodGroup(child))
	pod := st.MakePod().Name("child-0").UID("child-0").Namespace(ns).Node("n1").PodGroupName("child").Obj()
	if err := cache.AddPod(logger, pod); err != nil {
		t.Fatal(err)
	}
	state, err := cache.CompositePodGroupStates().Get(ns, "parent")
	if err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = state.GetDetachedChildren()
			}
		}
	}()
	for i := 0; i < 500; i++ {
		cache.RemoveGenericPodGroup(logger, fwk.NewGenericPodGroup(child))
		cache.AddGenericPodGroup(fwk.NewGenericPodGroup(child))
	}
	close(stop)
	wg.Wait()
}

// The live lister reads the unobserved pod groups while pod and pod group events change them.
// Run with -race.
func TestCache_UnobservedPodGroupsConcurrentRead(t *testing.T) {
	featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
		features.GenericWorkload:                 true,
		features.TopologyAwareWorkloadScheduling: true,
		features.CompositePodGroup:               true,
		features.TopologyChildPlacement:          true,
	})
	const ns = "ns1"
	logger, ctx := ktesting.NewTestContext(t)
	cache := newCache(ctx, time.Second, nil, true, true)
	cache.AddNode(logger, st.MakeNode().Name("n1").Obj())

	group := st.MakePodGroup().Name("group").Namespace(ns).UID("group").Obj()
	pod := st.MakePod().Name("group-0").UID("group-0").Namespace(ns).Node("n1").PodGroupName("group").Obj()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				for _, state := range cache.PodGroupStates().ListUnobserved(ns) {
					_ = state.ScheduledPods()
				}
			}
		}
	}()
	for i := 0; i < 500; i++ {
		if err := cache.AddPod(logger, pod); err != nil {
			t.Fatal(err)
		}
		cache.AddGenericPodGroup(fwk.NewGenericPodGroup(group))
		cache.RemoveGenericPodGroup(logger, fwk.NewGenericPodGroup(group))
		if err := cache.RemovePod(logger, pod); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
}
