package node

import (
	"context"
	"log/slog"
	"testing"

	v1 "github.com/laravel/zeropod/api/runtime/v1"
	"github.com/laravel/zeropod/manager/nodekey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func testMigration(name, source, target, containerID string) *v1.Migration {
	return &v1.Migration{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: v1.MigrationSpec{
			SourceNode: source,
			TargetNode: target,
			Containers: []v1.MigrationContainer{{Name: "app", ID: containerID}},
		},
	}
}

func testNodeWithKey(name, pin string) *corev1.Node {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if pin != "" {
		node.Annotations = map[string]string{nodekey.Annotation: pin}
	}
	return node
}

func newAuthorizeService(t *testing.T, objs ...client.Object) *nodeService {
	scheme := runtime.NewScheme()
	require.NoError(t, v1.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	return &nodeService{
		kube:     kube,
		nodeName: "node-a",
		log:      slog.Default(),
	}
}

func TestAuthorizeMigrationPeer(t *testing.T) {
	ns := newAuthorizeService(t,
		testNodeWithKey("node-a", "pin-a"),
		testNodeWithKey("node-b", "pin-b"),
		testNodeWithKey("node-c", "pin-c"),
		testNodeWithKey("node-d", ""),
		testMigration("app-1", "node-a", "node-b", "image-1"),
		testMigration("app-2", "node-x", "node-c", "image-2"),
		testMigration("app-3", "node-a", "", "image-3"),
		// a migration to a node without a published key
		testMigration("app-4", "node-a", "node-d", "image-4"),
	)
	ctx := context.Background()
	assert.NoError(t, ns.authorizeMigrationPeer(ctx, "pin-b", "image-1"))
	for name, tc := range map[string]struct{ pin, image string }{
		"key of another node":          {"pin-c", "image-1"},
		"our own key":                  {"pin-a", "image-1"},
		"unknown key":                  {"pin-x", "image-1"},
		"image of another migration":   {"pin-b", "image-2"},
		"migration from another node":  {"pin-c", "image-2"},
		"unclaimed migration":          {"pin-b", "image-3"},
		"target without published key": {"", "image-4"},
		"image without migration":      {"pin-b", "image-5"},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Error(t, ns.authorizeMigrationPeer(ctx, tc.pin, tc.image))
		})
	}
}
