package storage

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
)

// OpenBackend selects the configured shared snapshot store for both API and workers.
func OpenBackend(ctx context.Context, endpoint, localRoot string) (Backend, error) {
	region, ca, token := os.Getenv("CAS_S3_REGION"), os.Getenv("CAS_CA_FILE"), os.Getenv("CAS_AUTH_TOKEN")
	file := os.Getenv("CAS_S3_CREDENTIALS_FILE")
	if file != "" && region == "" {
		return nil, errors.New("CAS_S3_CREDENTIALS_FILE requires CAS_S3_REGION")
	}
	if endpoint == "" {
		if region != "" || ca != "" || token != "" {
			return nil, errors.New("CAS_HTTP_URL is required with remote CAS settings")
		}
		if localRoot == "" {
			return nil, nil
		}
		return NewLocalFSBackend(localRoot)
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") ||
		u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("CAS_HTTP_URL must be an HTTP(S) bucket URL without credentials, query or fragment")
	}
	if (region != "" || ca != "") && u.Scheme != "https" {
		return nil, errors.New("CAS_S3_REGION and CAS_CA_FILE require an HTTPS CAS_HTTP_URL")
	}
	if region != "" && token != "" {
		return nil, errors.New("CAS_S3_REGION and CAS_AUTH_TOKEN cannot be combined")
	}
	tr := http.DefaultTransport
	if ca != "" {
		pem, err := os.ReadFile(ca)
		if err != nil {
			return nil, fmt.Errorf("read CAS_CA_FILE: %w", err)
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(pem) {
			return nil, errors.New("CAS_CA_FILE contains no CA certificates")
		}
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}
		tr = t
	}
	client := newCASClient(tr)
	if region != "" || token != "" {
		client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	}
	backend := NewHTTPObjectStoreBackend(endpoint, token, client)
	if region != "" {
		var creds aws.CredentialsProvider
		if file != "" {
			creds, err = projectedS3Credentials(file)
		} else {
			var cfg aws.Config
			cfg, err = awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(region))
			creds = cfg.Credentials
		}
		if err != nil {
			return nil, fmt.Errorf("configure CAS credentials: %w", err)
		}
		backend.s3 = &s3Auth{credentials: creds, region: region,
			signer: v4.NewSigner(func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true })}
	}
	return backend, nil
}

func newCASClient(tr http.RoundTripper) *http.Client {
	if protocol.DefaultHTTPTransportWrapper != nil {
		tr = protocol.DefaultHTTPTransportWrapper("cas-http-client", tr)
	}
	return &http.Client{Timeout: 60 * time.Second, Transport: tr}
}

type s3Auth struct {
	credentials aws.CredentialsProvider
	region      string
	signer      *v4.Signer
}

func (s *s3Auth) sign(req *http.Request) error {
	ctx := req.Context()
	creds, err := s.credentials.Retrieve(ctx)
	if err != nil {
		return fmt.Errorf("load CAS signing credentials: %w", err)
	}
	// S3 permits unsigned payloads over TLS so checkpoints can stream once.
	const payload = "UNSIGNED-PAYLOAD"
	req.Header.Set("X-Amz-Content-Sha256", payload)
	return s.signer.SignHTTP(ctx, creds, req, payload, "s3", s.region, time.Now())
}
