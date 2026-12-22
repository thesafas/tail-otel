package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/thesafas/tail-otel/sampler"
)

func main() {
	configPath := flag.String("config", "config.json", "path to JSON config file")
	listen := flag.String("listen", "", "address to listen on (overrides config)")
	upstream := flag.String("upstream", "", "upstream OTLP/HTTP traces URL (overrides config)")
	flag.Parse()

	var (
		cfg sampler.Config
		err error
	)
	if *configPath != "" {
		cfg, err = sampler.LoadConfig(*configPath)
		if err != nil {
			log.Fatalf("load config: %v", err)
		}
	} else {
		cfg = sampler.DefaultConfig()
	}
	if *listen != "" {
		cfg.Listen = *listen
	}
	if *upstream != "" {
		cfg.Upstream = *upstream
	}
	if err := cfg.Validate(); err != nil {
		log.Fatalf("invalid config: %v", err)
	}

	proxy, err := sampler.NewProxy(cfg)
	if err != nil {
		log.Fatalf("create proxy: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	mux := http.NewServeMux()
	proxy.Register(mux)
	mux.Handle("GET /metrics", proxy.MetricsHandler())

	srv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Printf("shutdown: %v", err)
		}
	}()
	go proxy.Run(ctx)

	log.Printf("tail-otel listening on %s, forwarding to %s", cfg.Listen, cfg.Upstream)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("serve: %v", err)
	}
	proxy.FlushAll()
	log.Printf("tail-otel stopped")
}
