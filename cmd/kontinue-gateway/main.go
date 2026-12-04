package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/kontinue-sh/kontinue/internal/config"
	"github.com/kontinue-sh/kontinue/internal/gateway"
	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
)

func main() {
	var (
		httpCert    = config.EnvString(flag.CommandLine, "http-cert-file", "PEM certificate chain for HTTPS", "KONTINUE_HTTP_CERT_FILE")
		httpKey     = config.EnvString(flag.CommandLine, "http-key-file", "PEM private key for HTTPS", "KONTINUE_HTTP_KEY_FILE")
		listenAddr  = flag.String("listen", ":8080", "Edge HTTP/WebSocket proxy listen address")
		apiCA       = config.EnvString(flag.CommandLine, "apiserver-ca-file", "PEM CA bundle for the API server HTTPS connection", "KONTINUE_APISERVER_CA_FILE")
		apiURL      = flag.String("apiserver-url", getEnv("KONTINUE_APISERVER_URL", "http://127.0.0.1:8081"), "Kontinue API Server base URL")
		allowMemory = flag.Bool("allow-in-memory-stores", false, "Allow process-local stores when endpoints are absent for local development")
		redisAddr   = config.EnvString(flag.CommandLine, "redis-addr", "Redis host:port or connection URL (REDIS_URL, REDIS_ADDR)", "REDIS_URL", "REDIS_ADDR")
		baseDomain  = flag.String("base-domain", getEnv("KONTINUE_BASE_DOMAIN", "sandbox.local"), "Wildcard sandbox domain")
	)
	flag.Parse()
	serverTLS, err := config.HTTPServerTLS(*httpCert, *httpKey)
	if err != nil {
		log.Fatalf("configure HTTPS listener: %v", err)
	}
	catalog, err := store.OpenRuntimeCatalog(*redisAddr, *allowMemory)
	if err != nil {
		log.Fatalf("configure runtime catalog: %v", err)
	}
	defer catalog.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	prov, err := telemetry.Setup(ctx, telemetry.Config{ServiceName: "kontinue-gateway"})
	if err != nil {
		log.Fatalf("telemetry setup: %v", err)
	}
	defer func() { _ = prov.Shutdown(context.Background()) }()

	apiTLS, err := gateway.APIServerTLS(*apiURL, *apiCA)
	if err != nil {
		log.Fatalf("configure API server transport: %v", err)
	}
	gw := gateway.NewGateway(gateway.Config{
		TraceCredentials: telemetry.OperatorCredentialsFromEnv(),
		Catalog:          catalog,
		APIServerURL:     *apiURL,
		APIServerTLS:     apiTLS,
		BaseDomain:       *baseDomain,
		Recorder:         prov.Recorder(),
	})

	httpSrv := &http.Server{
		Addr:              *listenAddr,
		TLSConfig:         serverTLS,
		Handler:           gw.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		log.Printf("kontinue-gateway listening on %s -> apiserver %s", *listenAddr, *apiURL)
		if err := config.ListenHTTP(httpSrv); err != nil && err != http.ErrServerClosed {
			log.Fatalf("gateway error: %v", err)
		}
	}()

	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutCtx)
}

func getEnv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
