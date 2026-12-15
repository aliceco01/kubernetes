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
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	v1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	"k8s.io/apimachinery/pkg/runtime"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/informers"
	clientsetfake "k8s.io/client-go/kubernetes/fake"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/klog/v2"
	"k8s.io/ktesting"
	kubeschedulerconfigv1 "k8s.io/kube-scheduler/config/v1"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	configv1 "k8s.io/kubernetes/pkg/scheduler/apis/config/v1"
	"k8s.io/kubernetes/pkg/scheduler/backend/cache"
	internalqueue "k8s.io/kubernetes/pkg/scheduler/backend/queue"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/defaultbinder"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/defaultpreemption"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/noderesources"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/queuesort"
	"k8s.io/kubernetes/pkg/scheduler/framework/preemption"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	"k8s.io/kubernetes/pkg/scheduler/metrics"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
	tf "k8s.io/kubernetes/pkg/scheduler/testing/framework"
	"k8s.io/utils/ptr"
)

const (
	limitTestLowPriority  = int32(1)
	limitTestHighPriority = int32(100)
	limitTestGroup        = "g"
	limitTestOtherGroup   = "other"
)

// limitTestPod describes a pod of a pod limit test. An empty podGroup is a pod without a group.
type limitTestPod struct {
	name     string
	podGroup string
	priority int32
	node     string
	cpu      string
}

func (p limitTestPod) obj() *v1.Pod {
	w := st.MakePod().Name(p.name).UID(p.name).Namespace(testNamespace).Priority(p.priority)
	if p.podGroup != "" {
		w = w.PodGroupName(p.podGroup)
	}
	if p.cpu != "" {
		w = w.Req(map[v1.ResourceName]string{v1.ResourceCPU: p.cpu})
	}
	return w.Obj()
}

func limitTestNode(name, zone, cpu string) *v1.Node {
	return st.MakeNode().Name(name).Label("zone", zone).Capacity(map[v1.ResourceName]string{v1.ResourceCPU: cpu, v1.ResourcePods: "10"}).Obj()
}

// limitTestNominator returns the pods that a test nominated, with their priority and group.
type limitTestNominator struct {
	podsPerNode map[string][]fwk.PodInfo
}

var _ fwk.PodNominator = &limitTestNominator{}

func (n *limitTestNominator) AddNominatedPod(_ klog.Logger, pod fwk.PodInfo, nominatingInfo *fwk.NominatingInfo) {
	n.podsPerNode[nominatingInfo.NominatedNodeName] = append(n.podsPerNode[nominatingInfo.NominatedNodeName], pod)
}

func (n *limitTestNominator) DeleteNominatedPodIfExists(*v1.Pod) {}

func (n *limitTestNominator) UpdateNominatedPod(klog.Logger, *v1.Pod, fwk.PodInfo) {}

func (n *limitTestNominator) NominatedPodsForNode(_ klog.Logger, nodeName string) []fwk.PodInfo {
	return n.podsPerNode[nodeName]
}

// limitTestEnv is a framework with the pod limit and NodeResourcesFit as PreFilter and Filter plugins
// and a snapshot with the scheduled pods.
type limitTestEnv struct {
	fwk      framework.Framework
	snapshot *cache.Snapshot
	fts      feature.Features
}

func setLimitTestGates(t *testing.T, gateEnabled bool) {
	t.Helper()
	featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
		features.GenericWorkload:                 true,
		features.TopologyAwareWorkloadScheduling: true,
		features.CompositePodGroup:               true,
		features.PodGroupTopologyDistribution:    gateEnabled,
	})
	// The scheduling queue and preemption record metrics.
	metrics.Register()
}

// limitTestPodGroups returns group "g" with a limit of maxPods pods per zone and group "other" without a constraint.
func limitTestPodGroups(maxPods int32) []*schedulingv1beta1.PodGroup {
	return []*schedulingv1beta1.PodGroup{
		rootPodGroup(limitTestGroup, "", podsConstraintFor("zone", maxPods)),
		rootPodGroup(limitTestOtherGroup, ""),
	}
}

// newLimitTestEnv sets the feature gates and builds the environment. A nil nominator is replaced
// by a limitTestNominator.
func newLimitTestEnv(tCtx ktesting.TContext, t *testing.T, gateEnabled bool, maxPods int32, nodes []*v1.Node, scheduled []limitTestPod, nominator fwk.PodNominator, opts ...frameworkruntime.Option) *limitTestEnv {
	t.Helper()
	setLimitTestGates(t, gateEnabled)
	fts := feature.NewSchedulerFeaturesFromGates(utilfeature.DefaultFeatureGate)
	if nominator == nil {
		nominator = &limitTestNominator{podsPerNode: map[string][]fwk.PodInfo{}}
	}

	podGroups := limitTestPodGroups(maxPods)
	var scheduledPods []*v1.Pod
	for _, p := range scheduled {
		pod := p.obj()
		pod.Spec.NodeName = p.node
		scheduledPods = append(scheduledPods, pod)
	}
	snapshot := cache.NewTestSnapshotWithPodGroups(scheduledPods, nodes, podGroups, nil)
	if snapshot == nil {
		t.Fatal("failed to build snapshot")
	}
	informerFactory := informers.NewSharedInformerFactory(clientsetfake.NewClientset(), 0)
	schedFwk, err := tf.NewFramework(tCtx,
		[]tf.RegisterPluginFunc{
			tf.RegisterQueueSortPlugin(queuesort.Name, queuesort.New),
			tf.RegisterBindPlugin(defaultbinder.Name, defaultbinder.New),
			tf.RegisterPluginAsExtensions(noderesources.Name, frameworkruntime.FactoryAdapter(fts, noderesources.NewFit), "PreFilter", "Filter"),
			tf.RegisterPluginAsExtensions(Name, frameworkruntime.FactoryAdapter(fts, New), "PreFilter", "Filter"),
		}, "",
		append([]frameworkruntime.Option{
			frameworkruntime.WithPodNominator(nominator),
			frameworkruntime.WithSnapshotSharedLister(snapshot),
			frameworkruntime.WithMutableSnapshotLister(snapshot),
			frameworkruntime.WithInformerFactory(informerFactory),
			frameworkruntime.WithPodGroupManager(testPodGroupManager{snapshot}),
			frameworkruntime.WithLogger(tCtx.Logger()),
			frameworkruntime.WithPreemptionManager(func(fh fwk.Handle) fwk.PreemptionManager {
				return preemption.NewPreemptionManager(fh, fts)
			}),
		}, opts...)...,
	)
	if err != nil {
		t.Fatal(err)
	}
	informerFactory.StartWithContext(tCtx)
	informerFactory.WaitForCacheSyncWithContext(tCtx)
	return &limitTestEnv{fwk: schedFwk, snapshot: snapshot, fts: fts}
}

// preFilter runs the PreFilter plugins for pod, as a scheduling cycle does before Filter and before preemption.
func (e *limitTestEnv) preFilter(tCtx ktesting.TContext, t *testing.T, pod *v1.Pod) *framework.CycleState {
	t.Helper()
	state := framework.NewCycleState()
	if _, status, _ := e.fwk.RunPreFilterPlugins(tCtx, state, pod); !status.IsSuccess() {
		t.Fatalf("unexpected PreFilter status: %v", status)
	}
	return state
}

// TestPodDomainLimitPreemptionDryRun runs the dry run of DefaultPreemption with the pod limit as a
// PreFilter and Filter plugin. The dry run removes the lower priority pods of a node from the
// cycle state with RemovePod, runs Filter, and adds the pods back one by one with AddPod to keep
// those that are not in the way.
//
// Pods of a pod group are scheduled in a pod group cycle, which preempts with PodGroupPostFilter and
// not with this dry run. Both go through RunPreFilterExtensionRemovePod, RunPreFilterExtensionAddPod
// and RunFilterPluginsWithNominatedPods, which is what this test covers for the pod limit.
func TestPodDomainLimitPreemptionDryRun(t *testing.T) {
	threeNodes := []*v1.Node{limitTestNode("a1", "zone-a", "2"), limitTestNode("a2", "zone-a", "2"), limitTestNode("b1", "zone-b", "2")}
	tests := map[string]struct {
		disableGate bool
		nodes       []*v1.Node
		scheduled   []limitTestPod
		// wantVictims is the victims per candidate node.
		wantVictims map[string][]string
		// wantFull lists the nodes that are rejected because their domain is full.
		wantFull []string
	}{
		"victims outside the group do not open a full domain: only the other zone is a candidate": {
			nodes: threeNodes,
			scheduled: []limitTestPod{
				{name: "g-old", podGroup: limitTestGroup, priority: limitTestHighPriority, node: "a1", cpu: "1"},
				{name: "low-a1", priority: limitTestLowPriority, node: "a1", cpu: "1"},
				{name: "low-a2", podGroup: limitTestOtherGroup, priority: limitTestLowPriority, node: "a2", cpu: "2"},
				{name: "low-b1", priority: limitTestLowPriority, node: "b1", cpu: "2"},
			},
			wantVictims: map[string][]string{"b1": {"low-b1"}},
			wantFull:    []string{"a1", "a2"},
		},
		"no other zone: there is no candidate": {
			nodes: threeNodes[:2],
			scheduled: []limitTestPod{
				{name: "g-old", podGroup: limitTestGroup, priority: limitTestHighPriority, node: "a1", cpu: "1"},
				{name: "low-a1", priority: limitTestLowPriority, node: "a1", cpu: "1"},
				{name: "low-a2", podGroup: limitTestOtherGroup, priority: limitTestLowPriority, node: "a2", cpu: "2"},
			},
			wantVictims: map[string][]string{},
			wantFull:    []string{"a1", "a2"},
		},
		"the other zone has no lower priority pod: there is no candidate": {
			nodes: threeNodes,
			scheduled: []limitTestPod{
				{name: "g-old", podGroup: limitTestGroup, priority: limitTestHighPriority, node: "a1", cpu: "1"},
				{name: "low-a1", priority: limitTestLowPriority, node: "a1", cpu: "1"},
				{name: "low-a2", podGroup: limitTestOtherGroup, priority: limitTestLowPriority, node: "a2", cpu: "2"},
				{name: "high-b1", priority: limitTestHighPriority, node: "b1", cpu: "2"},
			},
			wantVictims: map[string][]string{},
			wantFull:    []string{"a1", "a2"},
		},
		// A pod group cycle fails when a scheduled pod of the group has another priority than the group,
		// so the scheduler does not get here with a lower priority pod of the same group. The case shows
		// that RemovePod opens the domain and that AddPod closes it again: the node has CPU for all
		// pods, and the pod of the group is a victim only because adding it back fills the domain.
		"a lower priority pod of the group is the one victim that opens the domain": {
			nodes: []*v1.Node{limitTestNode("a1", "zone-a", "4"), limitTestNode("a2", "zone-a", "4")},
			scheduled: []limitTestPod{
				{name: "g-low", podGroup: limitTestGroup, priority: limitTestLowPriority, node: "a1", cpu: "1"},
				{name: "low-a1", priority: limitTestLowPriority, node: "a1", cpu: "1"},
				{name: "low-a2", podGroup: limitTestOtherGroup, priority: limitTestLowPriority, node: "a2", cpu: "1"},
			},
			wantVictims: map[string][]string{"a1": {"g-low"}},
			// The pod of the group is not on a2, so no victim of a2 opens the zone.
			wantFull: []string{"a2"},
		},
		"gate disabled: the limit is ignored and nodes of the full zone are candidates": {
			disableGate: true,
			nodes:       threeNodes,
			scheduled: []limitTestPod{
				{name: "g-old", podGroup: limitTestGroup, priority: limitTestHighPriority, node: "a1", cpu: "1"},
				{name: "low-a1", priority: limitTestLowPriority, node: "a1", cpu: "1"},
				{name: "low-a2", podGroup: limitTestOtherGroup, priority: limitTestLowPriority, node: "a2", cpu: "2"},
				{name: "low-b1", priority: limitTestLowPriority, node: "b1", cpu: "2"},
			},
			wantVictims: map[string][]string{"a1": {"low-a1"}, "a2": {"low-a2"}, "b1": {"low-b1"}},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			tCtx := ktesting.Init(t)
			env := newLimitTestEnv(tCtx, t, !tt.disableGate, 1, tt.nodes, tt.scheduled, nil)
			preemptor := limitTestPod{name: "preemptor", podGroup: limitTestGroup, priority: limitTestHighPriority, cpu: "1"}.obj()
			state := env.preFilter(tCtx, t, preemptor)
			if got := state.GetSkipFilterPlugins().Has(Name); got != tt.disableGate {
				t.Fatalf("pod limit skipped by PreFilter: got %v, want %v", got, tt.disableGate)
			}

			v1Args := &kubeschedulerconfigv1.DefaultPreemptionArgs{}
			configv1.SetDefaults_DefaultPreemptionArgs(v1Args)
			args := &config.DefaultPreemptionArgs{}
			if err := configv1.Convert_v1_DefaultPreemptionArgs_To_config_DefaultPreemptionArgs(v1Args, args, nil); err != nil {
				t.Fatal(err)
			}
			pl, err := defaultpreemption.New(tCtx, args, env.fwk, env.fts)
			if err != nil {
				t.Fatal(err)
			}
			nodeInfos, err := env.snapshot.NodeInfos().List()
			if err != nil {
				t.Fatal(err)
			}
			candidates, nodeStatuses, err := pl.Evaluator.DryRunPreemption(tCtx, state, preemptor, nodeInfos, nil, 0, int32(len(nodeInfos)))
			if err != nil {
				t.Fatal(err)
			}

			gotVictims := map[string][]string{}
			for _, c := range candidates {
				var victims []string
				for _, pod := range c.Victims().Pods {
					victims = append(victims, pod.Name)
				}
				gotVictims[c.Name()] = victims
			}
			if diff := cmp.Diff(tt.wantVictims, gotVictims); diff != "" {
				t.Errorf("unexpected victims per candidate node (-want,+got):\n%s", diff)
			}
			for _, node := range tt.wantFull {
				status := nodeStatuses.Get(node)
				if status.Code() != fwk.Unschedulable || !strings.Contains(status.Message(), ErrReasonDomainFull) {
					t.Errorf("node %s: expected Unschedulable with %q, got %v", node, ErrReasonDomainFull, status)
				}
			}
			// The dry run works on clones: the state and the snapshot of the cycle are as before.
			for _, p := range tt.scheduled {
				nodeInfo, err := env.snapshot.NodeInfos().Get(p.node)
				if err != nil {
					t.Fatal(err)
				}
				found := false
				for _, pi := range nodeInfo.GetPods() {
					found = found || pi.GetPod().Name == p.name
				}
				if !found {
					t.Errorf("pod %s is missing from node %s after the dry run", p.name, p.node)
				}
			}
			if tt.disableGate {
				return
			}
			s, err := getPodDomainLimitState(state)
			if err != nil {
				t.Fatal(err)
			}
			wantCounts := map[string]int{"zone-a": 1}
			if diff := cmp.Diff(wantCounts, s.podsPerDomain); diff != "" {
				t.Errorf("the dry run changed the counts of the cycle state (-want,+got):\n%s", diff)
			}
		})
	}
}

// TestPodDomainLimitPreFilterExtensions removes and adds pods through the framework, as preemption does.
func TestPodDomainLimitPreFilterExtensions(t *testing.T) {
	nodes := []*v1.Node{limitTestNode("a1", "zone-a", "4"), limitTestNode("a2", "zone-a", "4")}
	scheduled := []limitTestPod{
		{name: "g-low", podGroup: limitTestGroup, priority: limitTestLowPriority, node: "a1"},
		{name: "other-low", podGroup: limitTestOtherGroup, priority: limitTestLowPriority, node: "a1"},
		{name: "plain-low", priority: limitTestLowPriority, node: "a1"},
	}
	for _, gateEnabled := range []bool{true, false} {
		name := "gate enabled"
		if !gateEnabled {
			name = "gate disabled"
		}
		t.Run(name, func(t *testing.T) {
			tCtx := ktesting.Init(t)
			env := newLimitTestEnv(tCtx, t, gateEnabled, 1, nodes, scheduled, nil)
			pod := limitTestPod{name: "incoming", podGroup: limitTestGroup, priority: limitTestHighPriority}.obj()
			state := env.preFilter(tCtx, t, pod)
			a1, err := env.snapshot.NodeInfos().Get("a1")
			if err != nil {
				t.Fatal(err)
			}
			a2, err := env.snapshot.NodeInfos().Get("a2")
			if err != nil {
				t.Fatal(err)
			}
			podInfos := map[string]fwk.PodInfo{}
			for _, pi := range a1.GetPods() {
				podInfos[pi.GetPod().Name] = pi
			}
			// With the gate disabled PreFilter returns Skip, the framework calls none of AddPod,
			// RemovePod and Filter, and both nodes pass all along. A call would fail on the missing state.
			closed := fwk.Unschedulable
			if !gateEnabled {
				closed = fwk.Success
			}
			check := func(step string, want fwk.Code) {
				t.Helper()
				for _, nodeInfo := range []fwk.NodeInfo{a1, a2} {
					if got := env.fwk.RunFilterPluginsWithNominatedPods(tCtx, state, pod, nodeInfo); got.Code() != want {
						t.Errorf("%s: node %s: expected %v, got %v", step, nodeInfo.Node().Name, want, got)
					}
				}
			}
			check("before any change", closed)
			for _, other := range []string{"other-low", "plain-low"} {
				if status := env.fwk.RunPreFilterExtensionRemovePod(tCtx, state, pod, podInfos[other], a1); !status.IsSuccess() {
					t.Fatal(status.AsError())
				}
			}
			check("pods outside the group removed", closed)
			if status := env.fwk.RunPreFilterExtensionRemovePod(tCtx, state, pod, podInfos["g-low"], a1); !status.IsSuccess() {
				t.Fatal(status.AsError())
			}
			// The zone is open on every node of the zone, not only on the node the pod was removed from.
			check("pod of the group removed", fwk.Success)
			for _, other := range []string{"other-low", "plain-low"} {
				if status := env.fwk.RunPreFilterExtensionAddPod(tCtx, state, pod, podInfos[other], a1); !status.IsSuccess() {
					t.Fatal(status.AsError())
				}
			}
			check("pods outside the group added back", fwk.Success)
			if status := env.fwk.RunPreFilterExtensionAddPod(tCtx, state, pod, podInfos["g-low"], a1); !status.IsSuccess() {
				t.Fatal(status.AsError())
			}
			check("pod of the group added back", closed)
		})
	}
}

// TestPodDomainLimitNominatedPods checks which nominated pods the pod limit counts when the framework
// adds them for Filter: RunFilterPluginsWithNominatedPods calls AddPod on a clone of the cycle state
// for the pods with equal or higher priority that are nominated to the filtered node.
// The nominator of the test returns the nominated pods as they are.
func TestPodDomainLimitNominatedPods(t *testing.T) {
	nodes := []*v1.Node{limitTestNode("a1", "zone-a", "8"), limitTestNode("a2", "zone-a", "8"), limitTestNode("b1", "zone-b", "8")}
	incoming := limitTestPod{name: "incoming", podGroup: limitTestGroup, priority: limitTestHighPriority}
	tests := map[string]struct {
		disableGate bool
		maxPods     int32
		scheduled   []limitTestPod
		// nominated are pending pods, nominated to their node.
		nominated []limitTestPod
		// want is the result of Filter with nominated pods per node. Without nominated pods all nodes pass.
		want map[string]fwk.Code
	}{
		"pod of the group with equal priority fills the zone of its node": {
			maxPods:   1,
			nominated: []limitTestPod{{name: "nominated", podGroup: limitTestGroup, priority: limitTestHighPriority, node: "a1"}},
			want:      map[string]fwk.Code{"a1": fwk.Unschedulable, "b1": fwk.Success},
		},
		"pod of the group with higher priority fills the zone of its node": {
			maxPods:   1,
			nominated: []limitTestPod{{name: "nominated", podGroup: limitTestGroup, priority: limitTestHighPriority + 1, node: "a1"}},
			want:      map[string]fwk.Code{"a1": fwk.Unschedulable, "b1": fwk.Success},
		},
		"pod of the group with lower priority is not counted": {
			maxPods:   1,
			nominated: []limitTestPod{{name: "nominated", podGroup: limitTestGroup, priority: limitTestHighPriority - 1, node: "a1"}},
			want:      map[string]fwk.Code{"a1": fwk.Success, "b1": fwk.Success},
		},
		"pod of another group is not counted": {
			maxPods:   1,
			nominated: []limitTestPod{{name: "nominated", podGroup: limitTestOtherGroup, priority: limitTestHighPriority, node: "a1"}},
			want:      map[string]fwk.Code{"a1": fwk.Success, "b1": fwk.Success},
		},
		"pod without a group is not counted": {
			maxPods:   1,
			nominated: []limitTestPod{{name: "nominated", priority: limitTestHighPriority, node: "a1"}},
			want:      map[string]fwk.Code{"a1": fwk.Success, "b1": fwk.Success},
		},
		"the pod's own nomination is not counted": {
			maxPods:   1,
			nominated: []limitTestPod{{name: incoming.name, podGroup: limitTestGroup, priority: limitTestHighPriority, node: "a1"}},
			want:      map[string]fwk.Code{"a1": fwk.Success, "b1": fwk.Success},
		},
		"maxPodsPerDomain 2: one nominated pod leaves the zone open": {
			maxPods:   2,
			nominated: []limitTestPod{{name: "nominated", podGroup: limitTestGroup, priority: limitTestHighPriority, node: "a1"}},
			want:      map[string]fwk.Code{"a1": fwk.Success, "b1": fwk.Success},
		},
		"maxPodsPerDomain 2: a nominated pod adds to a scheduled pod on another node of the zone": {
			maxPods:   2,
			scheduled: []limitTestPod{{name: "scheduled", podGroup: limitTestGroup, priority: limitTestHighPriority, node: "a2"}},
			nominated: []limitTestPod{{name: "nominated", podGroup: limitTestGroup, priority: limitTestHighPriority, node: "a1"}},
			want:      map[string]fwk.Code{"a1": fwk.Unschedulable, "b1": fwk.Success},
		},
		"maxPodsPerDomain 2: two nominated pods on the node fill the zone": {
			maxPods: 2,
			nominated: []limitTestPod{
				{name: "nominated-1", podGroup: limitTestGroup, priority: limitTestHighPriority, node: "a1"},
				{name: "nominated-2", podGroup: limitTestGroup, priority: limitTestHighPriority, node: "a1"},
			},
			want: map[string]fwk.Code{"a1": fwk.Unschedulable, "b1": fwk.Success},
		},
		// The framework adds the pods nominated to the filtered node only, so a nomination does not
		// hold the zone on the other nodes of the zone. The limit still holds: when the nominated
		// pod is scheduled, PreFilter counts the pod that took the zone.
		"a pod nominated to another node of the zone is not counted": {
			maxPods:   1,
			nominated: []limitTestPod{{name: "nominated", podGroup: limitTestGroup, priority: limitTestHighPriority, node: "a1"}},
			want:      map[string]fwk.Code{"a2": fwk.Success},
		},
		"gate disabled: a nominated pod of the group is not counted": {
			disableGate: true,
			maxPods:     1,
			nominated:   []limitTestPod{{name: "nominated", podGroup: limitTestGroup, priority: limitTestHighPriority, node: "a1"}},
			want:        map[string]fwk.Code{"a1": fwk.Success, "b1": fwk.Success},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			tCtx := ktesting.Init(t)
			env := newLimitTestEnv(tCtx, t, !tt.disableGate, tt.maxPods, nodes, tt.scheduled, nil)
			for _, p := range tt.nominated {
				podInfo, err := framework.NewPodInfo(p.obj())
				if err != nil {
					t.Fatal(err)
				}
				env.fwk.AddNominatedPod(tCtx.Logger(), podInfo, &fwk.NominatingInfo{NominatingMode: fwk.ModeOverride, NominatedNodeName: p.node})
			}

			pod := incoming.obj()
			state := env.preFilter(tCtx, t, pod)
			for node, want := range tt.want {
				nodeInfo, err := env.snapshot.NodeInfos().Get(node)
				if err != nil {
					t.Fatal(err)
				}
				status := env.fwk.RunFilterPluginsWithNominatedPods(tCtx, state, pod, nodeInfo)
				if status.Code() != want {
					t.Errorf("node %s with nominated pods: expected %v, got %v", node, want, status)
				}
				if want == fwk.Unschedulable && !strings.Contains(status.Message(), ErrReasonDomainFull) {
					t.Errorf("node %s with nominated pods: expected %q, got %v", node, ErrReasonDomainFull, status)
				}
				// Nominated pods are added to a clone, the state of the cycle does not count them.
				if status := env.fwk.RunFilterPlugins(tCtx, state, pod, nodeInfo); !status.IsSuccess() {
					t.Errorf("node %s without nominated pods: expected Success, got %v", node, status)
				}
			}
		})
	}
}

// TestPodDomainLimitNominatedPodInSchedulingQueue uses the scheduling queue as the nominator. Unlike
// the nominator of TestPodDomainLimitNominatedPods, the queue looks the nominated pod up by its
// name: a pod of the group that is nominated to a node has to fill the zone of the node while it
// waits in the queue, and also after the queue popped its pod group, which is when the other pods
// of the group are filtered.
func TestPodDomainLimitNominatedPodInSchedulingQueue(t *testing.T) {
	nodes := []*v1.Node{limitTestNode("a1", "zone-a", "8"), limitTestNode("b1", "zone-b", "8")}
	// The pods are in the queue. Once their pod group is popped for its scheduling cycle the
	// queue returns a nominated pod without its priority, so it is not added for any plugin.
	t.Run("pod group in the queue", func(t *testing.T) {
		tCtx := ktesting.Init(t)
		setLimitTestGates(t, true)
		podGroup := limitTestPodGroups(1)[0]
		nominated := limitTestPod{name: "nominated", podGroup: limitTestGroup, priority: limitTestHighPriority}.obj()
		incoming := limitTestPod{name: "incoming", podGroup: limitTestGroup, priority: limitTestHighPriority}.obj()
		queueSort, err := queuesort.New(tCtx, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		queue := internalqueue.NewTestQueueWithObjects(tCtx, queueSort.(fwk.QueueSortPlugin).Less, []runtime.Object{podGroup, nominated, incoming})
		queue.AddGenericPodGroup(tCtx.Logger(), fwk.NewGenericPodGroup(podGroup))
		queue.Add(tCtx, nominated)
		queue.Add(tCtx, incoming)
		env := newLimitTestEnv(tCtx, t, true, 1, nodes, nil, queue)
		podInfo, err := framework.NewPodInfo(nominated)
		if err != nil {
			t.Fatal(err)
		}
		env.fwk.AddNominatedPod(tCtx.Logger(), podInfo, &fwk.NominatingInfo{NominatingMode: fwk.ModeOverride, NominatedNodeName: "a1"})

		state := env.preFilter(tCtx, t, incoming)
		for node, want := range map[string]fwk.Code{"a1": fwk.Unschedulable, "b1": fwk.Success} {
			nodeInfo, err := env.snapshot.NodeInfos().Get(node)
			if err != nil {
				t.Fatal(err)
			}
			if status := env.fwk.RunFilterPluginsWithNominatedPods(tCtx, state, incoming, nodeInfo); status.Code() != want {
				t.Errorf("node %s with nominated pods: expected %v, got %v", node, want, status)
			}
		}
	})
}

// recordingPreemptionManager keeps the candidate that pod group preemption chose, in place of evicting its victims.
type recordingPreemptionManager struct {
	fwk.PreemptionManager
	fwk.PreemptionExecutor
	candidate fwk.PreemptionCandidate
}

func (m *recordingPreemptionManager) Executor() fwk.PreemptionExecutor { return m }

func (m *recordingPreemptionManager) ActuatePodGroupPreemption(_ context.Context, candidate fwk.PreemptionCandidate, _ fwk.PodGroupInfo, _ string) *fwk.Status {
	m.candidate = candidate
	return nil
}

type limitTestAssignment struct {
	nodeName   string
	podInfo    fwk.PodInfo
	cycleState fwk.CycleState
}

func (a *limitTestAssignment) GetNodeName() string           { return a.nodeName }
func (a *limitTestAssignment) GetPod() *v1.Pod               { return a.podInfo.GetPod() }
func (a *limitTestAssignment) GetPodInfo() fwk.PodInfo       { return a.podInfo }
func (a *limitTestAssignment) GetCycleState() fwk.CycleState { return a.cycleState }

// TestPodDomainLimitPodGroupPostFilter drives DefaultPreemption.PodGroupPostFilter, which is how a
// pod of a pod group preempts, with the pod limit as a PreFilter and Filter plugin. Preemption
// takes the lower priority pods out of the snapshot, schedules the group again on new cycle
// states, and adds back the victims it does not need.
func TestPodDomainLimitPodGroupPostFilter(t *testing.T) {
	threeNodes := []*v1.Node{limitTestNode("a1", "zone-a", "2"), limitTestNode("a2", "zone-a", "2"), limitTestNode("b1", "zone-b", "2")}
	tests := map[string]struct {
		disableGate bool
		scheduled   []limitTestPod
		wantCode    fwk.Code
		wantNode    string
		wantVictims []string
	}{
		"a victim in the full zone does not help: the pod goes to the other zone": {
			scheduled: []limitTestPod{
				{name: "g-old", podGroup: limitTestGroup, priority: limitTestHighPriority, node: "a1", cpu: "2"},
				{name: "low-a2", priority: limitTestLowPriority, node: "a2", cpu: "2"},
				{name: "low-b1", priority: limitTestLowPriority, node: "b1", cpu: "2"},
			},
			wantNode:    "b1",
			wantVictims: []string{"low-b1"},
		},
		"gate disabled: the node in the zone of the group's pod is used": {
			disableGate: true,
			scheduled: []limitTestPod{
				{name: "g-old", podGroup: limitTestGroup, priority: limitTestHighPriority, node: "a1", cpu: "2"},
				{name: "low-a2", priority: limitTestLowPriority, node: "a2", cpu: "2"},
				{name: "low-b1", priority: limitTestLowPriority, node: "b1", cpu: "2"},
			},
			wantNode:    "a2",
			wantVictims: []string{"low-a2"},
		},
		"every zone is full: no victim opens one": {
			scheduled: []limitTestPod{
				{name: "g-old-a", podGroup: limitTestGroup, priority: limitTestHighPriority, node: "a1", cpu: "1"},
				{name: "g-old-b", podGroup: limitTestGroup, priority: limitTestHighPriority, node: "b1", cpu: "1"},
				{name: "low-a2", priority: limitTestLowPriority, node: "a2", cpu: "2"},
				{name: "low-b1", priority: limitTestLowPriority, node: "b1", cpu: "1"},
			},
			wantCode: fwk.Unschedulable,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			tCtx := ktesting.Init(t)
			manager := &recordingPreemptionManager{}
			env := newLimitTestEnv(tCtx, t, !tt.disableGate, 1, threeNodes, tt.scheduled, nil,
				frameworkruntime.WithPreemptionManager(func(fh fwk.Handle) fwk.PreemptionManager {
					m := preemption.NewPreemptionManager(fh, feature.NewSchedulerFeaturesFromGates(utilfeature.DefaultFeatureGate))
					manager.PreemptionManager = m
					manager.PreemptionExecutor = m.Executor()
					return manager
				}),
			)
			pg, err := env.snapshot.PodGroups().Get(testNamespace, limitTestGroup)
			if err != nil {
				t.Fatal(err)
			}
			pg.Spec.Priority = ptr.To(limitTestHighPriority)
			preemptor := limitTestPod{name: "g-new", podGroup: limitTestGroup, priority: limitTestHighPriority, cpu: "2"}.obj()
			pgInfo := &framework.PodGroupInfo{GenericPodGroup: fwk.NewGenericPodGroup(pg), UnscheduledPods: []*v1.Pod{preemptor}}

			args := config.DefaultPreemptionArgs{}
			v1args := kubeschedulerconfigv1.DefaultPreemptionArgs{}
			configv1.SetDefaults_DefaultPreemptionArgs(&v1args)
			if err := configv1.Convert_v1_DefaultPreemptionArgs_To_config_DefaultPreemptionArgs(&v1args, &args, nil); err != nil {
				t.Fatal(err)
			}
			pl, err := defaultpreemption.New(tCtx, &args, env.fwk, env.fts)
			if err != nil {
				t.Fatal(err)
			}

			// schedule places the pod on the first node that passes Filter, on a cycle state
			// of its own, as the pod group algorithm does.
			schedulingRuns := 0
			schedule := func(ctx context.Context, groupState fwk.PodGroupCycleState) (*fwk.PodGroupAssignments, *fwk.Status) {
				schedulingRuns++
				state := framework.NewCycleState()
				state.SetPodGroupCycleState(groupState)
				if _, status, _ := env.fwk.RunPreFilterPlugins(ctx, state, preemptor); !status.IsSuccess() {
					return nil, status
				}
				nodeInfos, err := env.snapshot.NodeInfos().List()
				if err != nil {
					return nil, fwk.AsStatus(err)
				}
				for _, nodeInfo := range nodeInfos {
					if status := env.fwk.RunFilterPluginsWithNominatedPods(ctx, state, preemptor, nodeInfo); status.IsSuccess() {
						podInfo, err := framework.NewPodInfo(preemptor)
						if err != nil {
							return nil, fwk.AsStatus(err)
						}
						return &fwk.PodGroupAssignments{ProposedAssignments: []fwk.ProposedAssignment{
							&limitTestAssignment{nodeName: nodeInfo.Node().Name, podInfo: podInfo, cycleState: state},
						}}, nil
					}
				}
				return nil, fwk.NewStatus(fwk.Unschedulable, "no node passes Filter")
			}

			result, status := pl.PodGroupPostFilter(tCtx, framework.NewCycleState(), pgInfo, schedule)
			if status.Code() != tt.wantCode {
				t.Fatalf("expected %v, got %v: %v", tt.wantCode, status.Code(), status.Message())
			}
			if schedulingRuns == 0 {
				t.Errorf("expected pod group preemption to schedule the group again")
			}
			if !status.IsSuccess() {
				if manager.candidate != nil {
					t.Errorf("expected no victims, got %v", manager.candidate.Victims().Pods)
				}
				return
			}
			var gotNode string
			for key, info := range result.NominatingInfos {
				if key.Name == preemptor.Name && info != nil {
					gotNode = info.NominatedNodeName
				}
			}
			if gotNode != tt.wantNode {
				t.Errorf("expected the pod to be nominated to %s, got %q", tt.wantNode, gotNode)
			}
			var gotVictims []string
			if manager.candidate != nil {
				for _, pod := range manager.candidate.Victims().Pods {
					gotVictims = append(gotVictims, pod.Name)
				}
			}
			if diff := cmp.Diff(tt.wantVictims, gotVictims); diff != "" {
				t.Errorf("unexpected victims (-want,+got):\n%s", diff)
			}
		})
	}
}
