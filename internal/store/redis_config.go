package store

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// OpenRuntimeCatalog selects the shared runtime catalog used by each service.
func OpenRuntimeCatalog(endpoint string, allowMemory bool) (RuntimeCatalog, error) {
	if endpoint == "" {
		if !allowMemory {
			return nil, errors.New("configure REDIS_URL, REDIS_ADDR or --redis-addr; local development can set --allow-in-memory-stores")
		}
		return NewMemoryRuntimeCatalog(), nil
	}
	redisCatalog, err := OpenRedisRuntimeCatalog(endpoint)
	if err != nil {
		return nil, err
	}
	return redisCatalog, nil
}

// OpenRedisRuntimeCatalog accepts the existing host:port and Redis connection
// URLs. All three services use the same authentication and verification rules.
func OpenRedisRuntimeCatalog(endpoint string) (*RedisRuntimeCatalog, error) {
	opts, err := redisOptions(endpoint)
	if err != nil {
		return nil, err
	}
	return &RedisRuntimeCatalog{rdb: redis.NewClient(opts)}, nil
}

func redisOptions(endpoint string) (*redis.Options, error) {
	opts := &redis.Options{Addr: endpoint}
	isURL := strings.Contains(endpoint, "://")
	if isURL {
		if !strings.HasPrefix(endpoint, "redis://") && !strings.HasPrefix(endpoint, "rediss://") {
			return nil, errors.New("Redis URL must use redis or rediss")
		}
		var err error
		opts, err = redis.ParseURL(endpoint)
		if err != nil || opts.DB < 0 {
			return nil, errors.New("invalid Redis URL or connection options")
		}
	}
	if opts.Username == "" {
		opts.Username = os.Getenv("REDIS_USERNAME")
	}
	if opts.Password == "" {
		opts.Password = os.Getenv("REDIS_PASSWORD")
	}
	opts.ContextTimeoutEnabled = true
	ca, cert, key := os.Getenv("REDIS_CA_FILE"), os.Getenv("REDIS_CLIENT_CERT_FILE"), os.Getenv("REDIS_CLIENT_KEY_FILE")
	if (cert == "") != (key == "") {
		return nil, errors.New("Redis client certificate and key must be provided together")
	}
	if ca != "" || cert != "" {
		if isURL && opts.TLSConfig == nil {
			return nil, errors.New("Redis TLS files require a rediss URL or host:port")
		}
		if opts.TLSConfig == nil {
			opts.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
		}
	}
	if opts.TLSConfig == nil {
		return opts, nil
	}
	if opts.TLSConfig.InsecureSkipVerify {
		return nil, errors.New("Redis server certificate verification is required")
	}
	if ca != "" {
		raw, err := os.ReadFile(ca)
		if err != nil {
			return nil, fmt.Errorf("read Redis CA file: %w", err)
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(raw) {
			return nil, errors.New("Redis CA file contains no trusted certificates")
		}
		opts.TLSConfig.RootCAs = roots
	}
	if cert != "" {
		pair, err := tls.LoadX509KeyPair(cert, key)
		if err != nil {
			return nil, fmt.Errorf("load Redis client certificate and key: %w", err)
		}
		opts.TLSConfig.Certificates = []tls.Certificate{pair}
	}
	// go-redis v9.7's default TLS dialer does not carry the request context
	// through the handshake. Readiness and lifecycle deadlines still apply.
	if opts.DialTimeout == 0 {
		opts.DialTimeout = 5 * time.Second
	}
	dialer := &tls.Dialer{NetDialer: &net.Dialer{Timeout: opts.DialTimeout, KeepAlive: 5 * time.Minute}, Config: opts.TLSConfig}
	opts.Dialer = dialer.DialContext
	return opts, nil
}
