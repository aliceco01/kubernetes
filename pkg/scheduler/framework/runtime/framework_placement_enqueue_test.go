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

package runtime

import (
	"context"
	"testing"

	fwk "k8s.io/kube-scheduler/framework"
)

type placementGenerateOnlyPlugin struct{}

func (placementGenerateOnlyPlugin) Name() string { return "PlacementGenerateOnly" }
func (placementGenerateOnlyPlugin) GeneratePlacements(context.Context, fwk.PodGroupCycleState, fwk.PodGroupInfo, *fwk.Placement) (*fwk.GeneratePlacementsResult, *fwk.Status) {
	return nil, nil
}

// A PlacementGenerate plugin can reject a pod group, so its events must reach the queue.
func TestFillEnqueueExtensionsForPlacementGeneratePlugin(t *testing.T) {
	f := &frameworkImpl{}
	f.fillEnqueueExtensions(placementGenerateOnlyPlugin{})
	if len(f.enqueueExtensions) != 1 {
		t.Fatalf("expected 1 enqueue extension, got %d", len(f.enqueueExtensions))
	}
	if got := f.enqueueExtensions[0].Name(); got != "PlacementGenerateOnly" {
		t.Errorf("expected the default extension for PlacementGenerateOnly, got %q", got)
	}
}
