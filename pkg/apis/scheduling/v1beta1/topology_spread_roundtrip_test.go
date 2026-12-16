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

package v1beta1_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"k8s.io/api/scheduling/v1alpha3"
	"k8s.io/api/scheduling/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/kubernetes/pkg/api/legacyscheme"
	"k8s.io/utils/ptr"
)

// A peer limit with an empty groupSelector selects every group in the namespace, and without
// one it is invalid. The empty selector has to survive every encoding and both versions.
func TestTopologySpreadRoundTrip(t *testing.T) {
	topologySpread := []v1beta1.PodGroupTopologySpreadConstraint{
		{Type: v1beta1.PodGroupTopologySpreadPeerGroups, Key: "rack", MaxGroupsPerDomain: ptr.To[int32](1), GroupSelector: &metav1.LabelSelector{}},
		{Type: v1beta1.PodGroupTopologySpreadChildGroups, Key: "block", MaxGroupsPerDomain: ptr.To[int32](2)},
		{Type: v1beta1.PodGroupTopologySpreadPods, Key: "zone", MaxPodsPerDomain: ptr.To[int32](3)},
	}
	objects := map[string]runtime.Object{
		"PodGroup": &v1beta1.PodGroup{
			ObjectMeta: metav1.ObjectMeta{Name: "pg", Namespace: "ns"},
			Spec:       v1beta1.PodGroupSpec{SchedulingConstraints: &v1beta1.PodGroupSchedulingConstraints{TopologySpread: topologySpread}},
		},
		"CompositePodGroup": &v1beta1.CompositePodGroup{
			ObjectMeta: metav1.ObjectMeta{Name: "cpg", Namespace: "ns"},
			Spec:       v1beta1.CompositePodGroupSpec{SchedulingConstraints: &v1beta1.CompositePodGroupSchedulingConstraints{TopologySpread: topologySpread}},
		},
	}
	constraintsOf := func(obj runtime.Object) []v1beta1.PodGroupTopologySpreadConstraint {
		switch o := obj.(type) {
		case *v1beta1.PodGroup:
			return o.Spec.SchedulingConstraints.TopologySpread
		case *v1beta1.CompositePodGroup:
			return o.Spec.SchedulingConstraints.TopologySpread
		}
		t.Fatalf("unexpected type %T", obj)
		return nil
	}

	for kind, obj := range objects {
		for _, mediaType := range []string{runtime.ContentTypeJSON, runtime.ContentTypeProtobuf} {
			for _, gv := range []schema.GroupVersion{v1beta1.SchemeGroupVersion, v1alpha3.SchemeGroupVersion} {
				t.Run(kind+"/"+mediaType+"/"+gv.Version, func(t *testing.T) {
					info, ok := runtime.SerializerInfoForMediaType(legacyscheme.Codecs.SupportedMediaTypes(), mediaType)
					if !ok {
						t.Fatalf("no serializer for %s", mediaType)
					}
					// The API server stores and serves gv after converting through the internal type.
					internal, err := legacyscheme.Scheme.ConvertToVersion(obj, runtime.InternalGroupVersioner)
					if err != nil {
						t.Fatal(err)
					}
					data, err := runtime.Encode(legacyscheme.Codecs.EncoderForVersion(info.Serializer, gv), internal)
					if err != nil {
						t.Fatal(err)
					}
					if mediaType == runtime.ContentTypeJSON {
						for _, want := range []string{`"type":"PeerGroups"`, `"groupSelector":{}`, `"type":"ChildGroups"`, `"type":"Pods"`} {
							if !strings.Contains(string(data), want) {
								t.Errorf("expected %s in %s", want, data)
							}
						}
					}
					decoded, err := runtime.Decode(legacyscheme.Codecs.DecoderToVersion(info.Serializer, runtime.InternalGroupVersioner), data)
					if err != nil {
						t.Fatal(err)
					}
					got, err := legacyscheme.Scheme.ConvertToVersion(decoded, v1beta1.SchemeGroupVersion)
					if err != nil {
						t.Fatal(err)
					}
					if diff := cmp.Diff(topologySpread, constraintsOf(got)); diff != "" {
						t.Errorf("unexpected topologySpread after round trip (-want,+got):\n%s", diff)
					}
					if constraintsOf(got)[0].GroupSelector == nil {
						t.Error("the empty groupSelector was dropped")
					}
				})
			}
		}
	}
}

// The protobuf field numbers of key, maxGroupsPerDomain, maxPodsPerDomain and groupSelector
// are the ones they had before the type field was added, so bytes written without a type
// still decode into the same fields.
func TestTopologySpreadConstraintProtobufFieldNumbers(t *testing.T) {
	data := []byte{
		0x0a, 0x04, 'r', 'a', 'c', 'k', // field 1, key
		0x10, 0x02, // field 2, maxGroupsPerDomain
		0x18, 0x03, // field 3, maxPodsPerDomain
		0x22, 0x00, // field 4, groupSelector, empty
	}
	var got v1beta1.PodGroupTopologySpreadConstraint
	if err := got.Unmarshal(data); err != nil {
		t.Fatal(err)
	}
	want := v1beta1.PodGroupTopologySpreadConstraint{
		Key: "rack", MaxGroupsPerDomain: ptr.To[int32](2), MaxPodsPerDomain: ptr.To[int32](3), GroupSelector: &metav1.LabelSelector{},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("unexpected constraint (-want,+got):\n%s", diff)
	}

	want.Type = v1beta1.PodGroupTopologySpreadPeerGroups
	withType, err := want.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	// field 5, type
	if wantData := append(data, 0x2a, 0x0a, 'P', 'e', 'e', 'r', 'G', 'r', 'o', 'u', 'p', 's'); !bytes.Equal(withType, wantData) {
		t.Errorf("expected %x, got %x", wantData, withType)
	}
}
