// Package noderpc authenticates the API, CRI shim and worker peers on the worker RPC listener.
package noderpc

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/util/validation"
)

type Role string

const (
	API       Role = "apiserver"
	Worker    Role = "worker"
	Shim      Role = "cri-shim"
	uriPrefix      = "spiffe://kontinue.internal/"
)

// Identity holds the workload's expected URI and trusted RPC CA. A nil Identity
// selects the explicit development transport in the three command entry points.
type Identity struct {
	role              Role
	node              string
	roots             *x509.CertPool
	certFile, keyFile string
}

func Load(role Role, node string, allowPlaintext bool) (*Identity, error) {
	ca, cert, key := os.Getenv("NODE_RPC_CA_FILE"), os.Getenv("NODE_RPC_CERT_FILE"), os.Getenv("NODE_RPC_KEY_FILE")
	if allowPlaintext {
		if ca != "" || cert != "" || key != "" {
			return nil, errors.New("node RPC plaintext mode conflicts with certificate settings")
		}
		return nil, nil
	}
	if ca == "" || cert == "" || key == "" {
		return nil, errors.New("node RPC requires NODE_RPC_CA_FILE, NODE_RPC_CERT_FILE and NODE_RPC_KEY_FILE")
	}
	if (role != API && role != Worker && role != Shim) || (role == API && node != "") || (role != API && len(validation.IsDNS1123Subdomain(node)) != 0) {
		return nil, errors.New("invalid node RPC role or Kubernetes node name")
	}
	pem, err := os.ReadFile(ca)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, errors.New("node RPC CA file contains no certificates")
	}
	id := &Identity{
		role:     role,
		node:     node,
		roots:    roots,
		certFile: cert,
		keyFile:  key,
	}
	_, err = id.certificate()
	if err != nil {
		return nil, err
	}
	return id, nil
}

func identityURI(role Role, node string) string {
	if role == API {
		return uriPrefix + string(role)
	}
	return uriPrefix + string(role) + "/" + node
}

func workloadURI(cert *x509.Certificate) string {
	if cert == nil || len(cert.URIs) != 1 {
		return ""
	}
	return cert.URIs[0].String()
}

// Read the mounted key pair at each handshake so atomic Secret volume updates
// take effect without restarting the daemon or disturbing an active sandbox.
func (id *Identity) certificate() (*tls.Certificate, error) {
	cert, err := tls.LoadX509KeyPair(id.certFile, id.keyFile)
	if err != nil {
		return nil, err
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return nil, err
	}
	if workloadURI(leaf) != identityURI(id.role, id.node) {
		return nil, errors.New("node RPC certificate does not identify this workload")
	}
	opts := x509.VerifyOptions{
		Roots:         id.roots,
		Intermediates: x509.NewCertPool(),
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	for _, raw := range cert.Certificate[1:] {
		ca, err := x509.ParseCertificate(raw)
		if err != nil {
			return nil, err
		}
		opts.Intermediates.AddCert(ca)
	}
	if _, err := leaf.Verify(opts); err != nil {
		return nil, err
	}
	if id.role == Worker {
		opts.KeyUsages = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		if _, err := leaf.Verify(opts); err != nil {
			return nil, err
		}
	}
	cert.Leaf = leaf
	return &cert, nil
}

func (id *Identity) ClientCredentials(node string) (credentials.TransportCredentials, error) {
	if id == nil {
		return insecure.NewCredentials(), nil
	}
	if len(validation.IsDNS1123Subdomain(node)) != 0 {
		return nil, errors.New("node RPC requires the destination worker name")
	}
	return credentials.NewTLS(&tls.Config{
		MinVersion:           tls.VersionTLS13,
		RootCAs:              id.roots,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return id.certificate() },
		VerifyConnection: func(state tls.ConnectionState) error {
			// Standard TLS verification has already checked roots, EKU and host/IP.
			if len(state.PeerCertificates) == 0 || workloadURI(state.PeerCertificates[0]) != identityURI(Worker, node) {
				return fmt.Errorf("node RPC server does not identify worker %q", node)
			}
			return nil
		},
	}), nil
}

func (id *Identity) ServerOptions() []grpc.ServerOption {
	if id == nil {
		return nil
	}
	return []grpc.ServerOption{
		grpc.Creds(credentials.NewTLS(&tls.Config{
			MinVersion:     tls.VersionTLS13,
			ClientCAs:      id.roots,
			ClientAuth:     tls.RequireAndVerifyClientCert,
			GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return id.certificate() },
		})),
		grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionAge: 5 * time.Minute}),
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			if err := id.authorize(ctx, info.FullMethod); err != nil {
				return nil, err
			}
			return next(ctx, req)
		}),
		grpc.ChainStreamInterceptor(func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
			if err := id.authorize(stream.Context(), info.FullMethod); err != nil {
				return err
			}
			return next(srv, stream)
		}),
	}
}

func (id *Identity) authorize(ctx context.Context, method string) error {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "node RPC requires a client certificate")
	}
	auth, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(auth.State.VerifiedChains) == 0 {
		return status.Error(codes.Unauthenticated, "node RPC requires a verified client certificate")
	}
	chain := auth.State.VerifiedChains[0]
	now := time.Now()
	for _, cert := range chain {
		if now.Before(cert.NotBefore) || !now.Before(cert.NotAfter) {
			return status.Error(codes.Unauthenticated, "node RPC certificate has expired or is not yet valid")
		}
	}
	uri := workloadURI(chain[0])
	const nodeService = "/kontinue.node.v1.NodeControlService/"
	const peerService = "/kontinue.p2p.v1.NodeArenaP2PService/"
	switch method {
	case nodeService + "ReviewRetention", nodeService + "ReviewCapturedChunks", nodeService + "PullActivation", nodeService + "CheckLocalRestore", nodeService + "ActivateSlot", nodeService + "ActivateVolumeSlot", nodeService + "ReleaseSlot", nodeService + "PrewarmTemplate", nodeService + "PrepareCheckpoint", nodeService + "GetLatestSnapshotResult":
		if uri == identityURI(API, "") {
			return nil
		}
	case nodeService + "ExecuteCheckpoint":
		if uri == identityURI(Shim, id.node) {
			return nil
		}
	case peerService + "GetChunk", peerService + "GetManifest", peerService + "StreamChunks":
		node, ok := strings.CutPrefix(uri, uriPrefix+"worker/")
		if ok && len(validation.IsDNS1123Subdomain(node)) == 0 {
			return nil
		}
	}
	return status.Error(codes.PermissionDenied, "workload identity cannot invoke this node RPC")
}
