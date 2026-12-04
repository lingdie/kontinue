package store

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"
)

func TestRedisCredentialsAndTLSOptions(t *testing.T) {
	for _, key := range []string{"REDIS_CA_FILE", "REDIS_CLIENT_KEY_FILE", "REDIS_CLIENT_CERT_FILE"} {
		t.Setenv(key, "")
	}
	t.Setenv("REDIS_USERNAME", "worker")
	t.Setenv("REDIS_PASSWORD", "fixture-password")
	o, err := redisOptions("redis.internal:6379")
	if err != nil || o.TLSConfig != nil || o.Username != "worker" || o.Password != "fixture-password" || !o.ContextTimeoutEnabled {
		t.Fatal("legacy endpoint settings changed")
	}
	o, err = redisOptions("rediss://url-user:url-pass@redis.internal:6380/2")
	if err != nil || o.TLSConfig == nil || o.TLSConfig.ServerName != "redis.internal" || o.TLSConfig.InsecureSkipVerify || o.Username != "url-user" || o.Password != "url-pass" || o.DB != 2 {
		t.Fatal("invalid secure connection settings")
	}
	if _, err := redisOptions("rediss://operator:fixture-password@host/bad-db"); err == nil || strings.Contains(err.Error(), "fixture-password") {
		t.Fatal("invalid URL should fail without disclosing credentials")
	}
	t.Setenv("REDIS_CLIENT_CERT_FILE", "missing")
	if _, err := redisOptions("rediss://host"); err == nil {
		t.Fatal("incomplete key pair was accepted")
	}
	t.Setenv("REDIS_CLIENT_KEY_FILE", "missing")
	if _, err := redisOptions("redis://host"); err == nil {
		t.Fatal("TLS configuration was ignored for a plaintext URL")
	}
}

func TestRedisTLSHandshakeHonorsTheRequestDeadline(t *testing.T) {
	for _, key := range []string{"REDIS_CA_FILE", "REDIS_CLIENT_KEY_FILE", "REDIS_CLIENT_CERT_FILE"} {
		t.Setenv(key, "")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	o, err := redisOptions("rediss://" + listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = o.Dialer(ctx, "tcp", listener.Addr().String())
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Second {
		t.Fatalf("TLS handshake outlived the deadline: %v", err)
	}
}

func TestRuntimeCatalogRequiresExplicitMemoryMode(t *testing.T) {
	if c, err := OpenRuntimeCatalog("", false); c != nil || err == nil {
		t.Fatal("missing shared Redis endpoint accepted")
	}
	c, err := OpenRuntimeCatalog("", true)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := c.(*MemoryRuntimeCatalog); !ok {
		t.Fatal("local catalog unavailable")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if c, err := OpenRuntimeCatalog("unknown://invalid", true); c != nil || err == nil {
		t.Fatal("discarded an explicitly configured endpoint")
	}
}
