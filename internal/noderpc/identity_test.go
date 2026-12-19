package noderpc

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

type fixtureCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	file string
}

func writePEM(t *testing.T, path, typ string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: data}), 0600); err != nil {
		t.Fatal(err)
	}
}

func newCA(t *testing.T) fixtureCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	root := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, root, root, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "ca.pem")
	writePEM(t, file, "CERTIFICATE", der)
	return fixtureCA{cert, key, file}
}

func (ca fixtureCA) issue(t *testing.T, dir string, role Role, node string) *Identity {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	uri, err := url.Parse(identityURI(role, node))
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 100))
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{
		SerialNumber: serial,
		URIs:         []*url.URL{uri},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
	}
	if role == Worker {
		cert.ExtKeyUsage = append(cert.ExtKeyUsage, x509.ExtKeyUsageServerAuth)
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	keyFile, certFile := filepath.Join(dir, "tls.key"), filepath.Join(dir, "tls.crt")
	writePEM(t, keyFile, "EC PRIVATE KEY", keyDER)
	writePEM(t, certFile, "CERTIFICATE", der)
	t.Setenv("NODE_RPC_CERT_FILE", certFile)
	t.Setenv("NODE_RPC_KEY_FILE", keyFile)
	t.Setenv("NODE_RPC_CA_FILE", ca.file)
	id, err := Load(role, node, false)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

type fixtureRPC struct {
	protocol.NodeControlServer
	protocol.NodeArenaP2PServer
}

func (fixtureRPC) ReviewRetention(context.Context, *protocol.RetentionReview) (*protocol.RetentionReviewResponse, error) {
	return &protocol.RetentionReviewResponse{}, nil
}
func (fixtureRPC) ReviewCapturedChunks(context.Context, *protocol.CaptureReview) (*protocol.CaptureReviewResponse, error) {
	return &protocol.CaptureReviewResponse{}, nil
}

func (fixtureRPC) CheckLocalRestore(context.Context, *protocol.CheckLocalRestoreRequest) (*protocol.CheckLocalRestoreResponse, error) {
	return &protocol.CheckLocalRestoreResponse{}, nil
}
func (fixtureRPC) ActivateSlot(context.Context, *protocol.ActivateSlotRequest) (*protocol.ActivateSlotResponse, error) {
	return &protocol.ActivateSlotResponse{}, nil
}
func (fixtureRPC) ExecuteCheckpoint(context.Context, *protocol.ExecuteCheckpointRequest) (*protocol.ExecuteCheckpointResponse, error) {
	return &protocol.ExecuteCheckpointResponse{}, nil
}
func (fixtureRPC) GetChunk(context.Context, *protocol.GetChunkRequest) (*protocol.GetChunkResponse, error) {
	return &protocol.GetChunkResponse{}, nil
}
func (fixtureRPC) StreamChunks(_ *protocol.StreamChunksRequest, stream protocol.NodeArenaStreamServer) error {
	return stream.Send(&protocol.ChunkFrame{})
}

func TestMutualTLSAndNodeRPCRoles(t *testing.T) {
	ca := newCA(t)
	workerDir := t.TempDir()
	worker := ca.issue(t, workerDir, Worker, "node-a")
	srv := grpc.NewServer(worker.ServerOptions()...)
	defer srv.Stop()
	protocol.RegisterNodeControlServer(srv, fixtureRPC{})
	protocol.RegisterNodeArenaP2PServer(srv, fixtureRPC{})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(lis)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dial := func(creds credentials.TransportCredentials) *grpc.ClientConn {
		t.Helper()
		conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(creds))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	for _, tc := range []struct {
		role                      Role
		node                      string
		control, checkpoint, peer codes.Code
	}{
		{API, "", codes.OK, codes.PermissionDenied, codes.PermissionDenied},
		{Shim, "node-a", codes.PermissionDenied, codes.OK, codes.PermissionDenied},
		{Shim, "node-b", codes.PermissionDenied, codes.PermissionDenied, codes.PermissionDenied},
		{Worker, "node-b", codes.PermissionDenied, codes.PermissionDenied, codes.OK},
	} {
		t.Run(string(tc.role)+tc.node, func(t *testing.T) {
			id := ca.issue(t, t.TempDir(), tc.role, tc.node)
			creds, err := id.ClientCredentials("node-a")
			if err != nil {
				t.Fatal(err)
			}
			conn := dial(creds)
			control := protocol.NewNodeControlClient(conn)
			peerRPC := protocol.NewNodeArenaP2PClient(conn)
			if _, err := control.ReviewRetention(ctx, &protocol.RetentionReview{}); status.Code(err) != tc.control {
				t.Fatalf("retention review: %v", err)
			}
			if _, err := control.ReviewCapturedChunks(ctx, &protocol.CaptureReview{}); status.Code(err) != tc.control {
				t.Fatalf("capture review: %v", err)
			}
			if _, err := control.CheckLocalRestore(ctx, &protocol.CheckLocalRestoreRequest{}); status.Code(err) != tc.control {
				t.Fatalf("control: %v", err)
			}
			if _, err := control.CheckLocalRestore(ctx, &protocol.CheckLocalRestoreRequest{SnapshotID: "snapshot"}); status.Code(err) != tc.control {
				t.Fatalf("local restore probe: %v", err)
			}
			if _, err := control.ActivateSlot(ctx, &protocol.ActivateSlotRequest{EgressTenant: "tenant"}); status.Code(err) != tc.control {
				t.Fatalf("protected activation: %v", err)
			}
			if _, err := control.ActivateSlot(ctx, &protocol.ActivateSlotRequest{VolumeStoreID: "site"}); status.Code(err) != tc.control {
				t.Fatalf("volume activation: %v", err)
			}
			if _, err := control.ExecuteCheckpoint(ctx, &protocol.ExecuteCheckpointRequest{}); status.Code(err) != tc.checkpoint {
				t.Fatalf("checkpoint: %v", err)
			}
			if _, err := peerRPC.GetChunk(ctx, &protocol.GetChunkRequest{}); status.Code(err) != tc.peer {
				t.Fatalf("get chunk: %v", err)
			}
			stream, err := peerRPC.StreamChunks(ctx, &protocol.StreamChunksRequest{})
			if err == nil {
				_, err = stream.Recv()
			}
			if status.Code(err) != tc.peer {
				t.Fatalf("stream chunks: %v", err)
			}
		})
	}
	api := ca.issue(t, t.TempDir(), API, "")
	check := func(id *Identity, node string, want codes.Code) {
		t.Helper()
		creds, err := id.ClientCredentials(node)
		if err != nil {
			t.Fatal(err)
		}
		_, err = protocol.NewNodeControlClient(dial(creds)).CheckLocalRestore(ctx, &protocol.CheckLocalRestoreRequest{})
		if status.Code(err) != want {
			t.Fatalf("destination %s: got %v, want %s", node, err, want)
		}
	}
	check(api, "node-b", codes.Unavailable)
	check(newCA(t).issue(t, t.TempDir(), API, ""), "node-a", codes.Unavailable)
	noCert := credentials.NewTLS(&tls.Config{RootCAs: worker.roots, MinVersion: tls.VersionTLS13})
	if _, err := protocol.NewNodeControlClient(dial(noCert)).CheckLocalRestore(ctx, &protocol.CheckLocalRestoreRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("missing certificate: %v", err)
	}
	// New connections reload the mounted files and reject a misissued replacement.
	ca.issue(t, workerDir, Worker, "node-b")
	check(api, "node-a", codes.Unavailable)
	ca.issue(t, workerDir, Worker, "node-a")
	check(api, "node-a", codes.OK)
}

func TestRequireCredentialConfiguration(t *testing.T) {
	for _, key := range []string{"NODE_RPC_CA_FILE", "NODE_RPC_CERT_FILE", "NODE_RPC_KEY_FILE"} {
		t.Setenv(key, "")
	}
	if _, err := Load(API, "", false); err == nil {
		t.Fatal("missing TLS configuration")
	}
	if id, err := Load(API, "", true); err != nil || id != nil {
		t.Fatalf("explicit development mode: %v", err)
	}
	t.Setenv("NODE_RPC_CERT_FILE", "partial")
	if _, err := Load(API, "", true); err == nil {
		t.Fatal("ignored partial TLS configuration")
	}
}
