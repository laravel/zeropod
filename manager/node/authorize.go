package node

import (
	"context"
	"fmt"
	"slices"
	"time"

	v1 "github.com/laravel/zeropod/api/runtime/v1"
	"github.com/laravel/zeropod/manager/nodekey"
)

const publishTimeout = 30 * time.Second

// authorizeMigrationPeer returns nil if there is a migration of containerID
// from this node whose target node published peerPin as its key.
func (ns *nodeService) authorizeMigrationPeer(ctx context.Context, peerPin, containerID string) error {
	migrations := &v1.MigrationList{}
	if err := ns.kube.List(ctx, migrations); err != nil {
		return fmt.Errorf("listing migrations: %w", err)
	}
	for _, mig := range migrations.Items {
		if mig.Spec.SourceNode != ns.nodeName || mig.Spec.TargetNode == "" {
			continue
		}
		if !slices.ContainsFunc(mig.Spec.Containers, func(ctr v1.MigrationContainer) bool {
			return ctr.ID == containerID
		}) {
			continue
		}
		targetPin, err := nodekey.Get(ctx, ns.kube, mig.Spec.TargetNode)
		if err != nil {
			ns.log.Debug("getting key of target node", "node", mig.Spec.TargetNode, "error", err)
			continue
		}
		if targetPin == peerPin {
			return nil
		}
	}
	return fmt.Errorf("no migration of container %s from %s to the node with key %s", containerID, ns.nodeName, peerPin)
}
