package apiserver

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"go.opentelemetry.io/otel/attribute"
)

// KubeletCheckpointer triggers Kubernetes's native node-local Checkpoint API:
// POST https://<node-ip>:<port>/checkpoint/{namespace}/{pod}/{container}?timeout=60
type KubeletCheckpointer interface {
	CheckpointContainer(ctx context.Context, nodeIP string, kubeletPort int, namespace, podName, containerName string, timeoutSec int) ([]string, error)
}

type HTTPSKubeletClient struct {
	httpClient  *http.Client
	bearerToken string
	tokenPath   string
}

const serviceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount"

func NewHTTPSKubeletClient(bearerToken, caFile string, insecureSkipVerify bool) (*HTTPSKubeletClient, error) {
	if insecureSkipVerify && caFile != "" {
		return nil, errors.New("a kubelet CA file requires TLS verification")
	}
	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: insecureSkipVerify,
	}
	if !insecureSkipVerify {
		path := caFile
		if path == "" {
			path = serviceAccountDir + "/ca.crt"
		}
		pem, err := os.ReadFile(path)
		switch {
		case err == nil:
			roots := x509.NewCertPool()
			if !roots.AppendCertsFromPEM(pem) {
				return nil, fmt.Errorf("no trusted certificates in kubelet CA file %s", path)
			}
			tlsCfg.RootCAs = roots
		case caFile == "" && errors.Is(err, os.ErrNotExist):
			// Standalone installations without a service account use system roots.
		default:
			return nil, fmt.Errorf("read kubelet CA: %w", err)
		}
	}
	baseTr := &http.Transport{
		TLSClientConfig:     tlsCfg,
		MaxIdleConnsPerHost: 16,
	}
	return &HTTPSKubeletClient{
		httpClient: &http.Client{
			Timeout:       90 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			Transport:     telemetry.NewTracingTransport("kubelet-checkpoint-client", baseTr),
		},
		bearerToken: bearerToken,
		tokenPath:   serviceAccountDir + "/token",
	}, nil
}

type kubeletCheckpointResp struct {
	Items []string `json:"items"`
}

func (c *HTTPSKubeletClient) CheckpointContainer(
	ctx context.Context,
	nodeIP string,
	kubeletPort int,
	namespace, podName, containerName string,
	timeoutSec int,
) ([]string, error) {
	if kubeletPort <= 0 {
		kubeletPort = 10250
	}
	if timeoutSec <= 0 {
		timeoutSec = 60
	}
	ctx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "kubelet.checkpoint_api",
		attribute.String("k8s.namespace", namespace),
		attribute.String("k8s.pod", podName),
		attribute.String("k8s.container", containerName),
		attribute.String("k8s.node_ip", nodeIP),
	)
	var retErr error
	defer func() { telemetry.EndSpan(span, retErr) }()

	urlStr := fmt.Sprintf("https://%s/checkpoint/%s/%s/%s?timeout=%d",
		net.JoinHostPort(nodeIP, strconv.Itoa(kubeletPort)), url.PathEscape(namespace), url.PathEscape(podName), url.PathEscape(containerName), timeoutSec)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, urlStr, nil)
	if err != nil {
		retErr = err
		return nil, err
	}
	tok := c.resolveToken()
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		retErr = fmt.Errorf("POST kubelet checkpoint %s/%s: %w", namespace, podName, err)
		return nil, retErr
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, (64<<10)+1))
	if err != nil {
		retErr = err
		return nil, err
	}
	if len(body) > 64<<10 {
		retErr = errors.New("kubelet checkpoint response exceeds 64 KiB")
		return nil, retErr
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		retErr = fmt.Errorf("kubelet checkpoint status %d: %s", resp.StatusCode, string(body))
		return nil, retErr
	}
	var parsed kubeletCheckpointResp
	if err := json.Unmarshal(body, &parsed); err != nil {
		retErr = fmt.Errorf("parse kubelet checkpoint response: %w", err)
		return nil, retErr
	}
	return parsed.Items, nil
}

func (c *HTTPSKubeletClient) resolveToken() string {
	if c.bearerToken != "" {
		return c.bearerToken
	}
	if b, err := os.ReadFile(c.tokenPath); err == nil {
		return strings.TrimSpace(string(b))
	}
	return ""
}
