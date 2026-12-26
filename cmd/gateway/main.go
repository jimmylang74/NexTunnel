package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/nexTunnel/nexTunnel/internal/config"
	"github.com/nexTunnel/nexTunnel/internal/gateway"
	"github.com/nexTunnel/nexTunnel/internal/log"
)

var (
	version   = "dev"
	buildTime = "unknown"
)

func main() {
	configPath := flag.String("config", "gateway.yaml", "Path to configuration file")
	daemon := flag.Bool("daemon", false, "Run in daemon mode (no stdin/stdout dependency)")
	showVersion := flag.Bool("version", false, "Show version information")
	flag.Parse()

	if *showVersion {
		println("NexTunnel Gateway", version, "build:", buildTime)
		os.Exit(0)
	}

	// Load configuration
	cfg, err := config.LoadGatewayConfig(*configPath)
	if err != nil {
		fprintf(os.Stderr, "Failed to load config: %v\n", err)
		os.Exit(1)
	}

	// Apply daemon flag from command line (overrides config)
	if *daemon {
		cfg.Daemon = true
	}

	// Initialize logging
	if err := log.Init(cfg.LogFile, cfg.Daemon); err != nil {
		fprintf(os.Stderr, "Failed to init logging: %v\n", err)
		os.Exit(1)
	}
	defer log.Close()

	log.Infof("NexTunnel Gateway %s starting...", version)
	log.Infof("Node port: %d, Client port: %d", cfg.NodePort, cfg.ClientPort)

	// Create server
	srv, err := gateway.NewServer(cfg)
	if err != nil {
		log.Errorf("Failed to create server: %v", err)
		os.Exit(1)
	}

	// Setup context with signal handling
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		log.Infof("Received signal %v, shutting down...", sig)
		cancel()
	}()

	// Start server (blocks until context is cancelled)
	if err := srv.Start(ctx); err != nil {
		log.Errorf("Server error: %v", err)
		os.Exit(1)
	}

	log.Infof("Gateway stopped.")
}

func fprintf(f *os.File, format string, v ...interface{}) {
	// Simple fprintf for stderr before logger is initialized
	fmt.Fprintf(f, format, v...)
}
