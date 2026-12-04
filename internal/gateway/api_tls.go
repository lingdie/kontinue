package gateway

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/url"
	"os"
)

func APIServerTLS(endpoint, caFile string) (*tls.Config, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" ||
		(u.Scheme != "https" && u.Scheme != "http") {
		return nil, errors.New("API server URL must be an HTTP(S) endpoint without credentials, query or fragment")
	}
	if u.Scheme == "http" {
		if caFile != "" {
			return nil, errors.New("API server CA requires an HTTPS endpoint")
		}
		return nil, nil
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, err
		}
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("API server CA file contains no CA certificates")
		}
	}
	return cfg, nil
}
