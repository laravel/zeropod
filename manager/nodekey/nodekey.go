// Package nodekey pins the TLS keys of the managers to the node they are
// running on. Each manager publishes a hash of its public key in an
// annotation on its own node object. An admission policy only allows the
// manager running on a node to change that annotation, so a published key can
// be trusted to belong to the manager of that node. The CA the certificates are
// signed with is available on every node and does not identify the peer.
package nodekey

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	Annotation = "zeropod.ctrox.dev/node-key"
	pinPrefix  = "sha256:"
)

// Pin returns the pin of the public key of cert.
func Pin(cert *x509.Certificate) string {
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return pinPrefix + hex.EncodeToString(sum[:])
}

// PeerPin returns the pin of the key of the peer certificate of a TLS
// connection.
func PeerPin(state tls.ConnectionState) (string, error) {
	if len(state.PeerCertificates) == 0 {
		return "", errors.New("peer did not present a certificate")
	}
	return Pin(state.PeerCertificates[0]), nil
}

// Get returns the pin published on node nodeName.
func Get(ctx context.Context, reader client.Reader, nodeName string) (string, error) {
	if nodeName == "" {
		return "", errors.New("node name is empty")
	}
	node := &corev1.Node{}
	if err := reader.Get(ctx, types.NamespacedName{Name: nodeName}, node); err != nil {
		return "", fmt.Errorf("getting node %s: %w", nodeName, err)
	}
	pin := node.Annotations[Annotation]
	if pin == "" {
		return "", fmt.Errorf("node %s has no published key", nodeName)
	}
	return pin, nil
}

// Publish sets the pin on node nodeName.
func Publish(ctx context.Context, c client.Client, nodeName, pin string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		node := &corev1.Node{}
		if err := c.Get(ctx, types.NamespacedName{Name: nodeName}, node); err != nil {
			return err
		}
		if node.Annotations[Annotation] == pin {
			return nil
		}
		if node.Annotations == nil {
			node.Annotations = map[string]string{}
		}
		node.Annotations[Annotation] = pin
		return c.Update(ctx, node)
	})
}

// VerifyPeer returns a copy of tlsConfig which only accepts a peer presenting
// a certificate with a key matching pin, in addition to the regular
// verification of tlsConfig.
func VerifyPeer(tlsConfig *tls.Config, pin string) *tls.Config {
	cfg := tlsConfig.Clone()
	cfg.VerifyConnection = func(state tls.ConnectionState) error {
		peerPin, err := PeerPin(state)
		if err != nil {
			return err
		}
		if pin == "" || peerPin != pin {
			return fmt.Errorf("peer key %s does not match pinned key %s", peerPin, pin)
		}
		return nil
	}
	return cfg
}
