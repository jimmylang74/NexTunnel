package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/nexTunnel/nexTunnel/internal/agent"
	"github.com/nexTunnel/nexTunnel/internal/config"
	"github.com/nexTunnel/nexTunnel/internal/log"
)

var (
	version   = "dev"
	buildTime = "unknown"
)

func main() {
	configPath := flag.String("config", "", "Path to configuration file (default: tunnel-agent.yaml)")
	vpsAddress := flag.String("vps", "", "VPS address for first-run bootstrap (IP:port)")
	daemon := flag.Bool("daemon", false, "Run in daemon mode (no stdin/stdout dependency)")
	showVersion := flag.Bool("version", false, "Show version information")
	flag.Parse()

	if *showVersion {
		fmt.Println("NexTunnel Tunnel-Agent", version, "build:", buildTime)
		fmt.Println("Client name:", agent.BuildClientName)
		os.Exit(0)
	}

	// Determine config path
	cfgPath := *configPath
	if cfgPath == "" {
		cfgPath = config.DefaultConfigPath("tunnel-agent")
	}

	// Check if config exists
	if !config.ConfigExists(cfgPath) {
		// First run: need VPS address
		if *vpsAddress == "" {
			fmt.Fprintln(os.Stderr, "Error: No config file found. This appears to be a first run.")
			fmt.Fprintln(os.Stderr, "Please specify the VPS address with --vps IP:PORT")
			fmt.Fprintln(os.Stderr, "Example: tunnel-agent --vps 1.2.3.4:9001")
			os.Exit(1)
		}

		// Initialize logging for bootstrap
		if err := log.Init("nextunnel-client.log", *daemon); err != nil {
			fmt.Fprintf(os.Stderr, "Failed to init logging: %v\n", err)
			os.Exit(1)
		}
		defer log.Close()

		// Bootstrap: connect, fetch nodes, generate config
		if err := agent.Bootstrap(*vpsAddress, cfgPath); err != nil {
			log.Errorf("Bootstrap failed: %v", err)
			os.Exit(1)
		}
		// Bootstrap complete, exit (user should restart)
		os.Exit(0)
	}

	// Normal run: load config
	cfg, err := config.LoadAgentConfig(cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to load config: %v\n", err)
		os.Exit(1)
	}

	// Apply daemon flag
	if *daemon {
		cfg.Daemon = true
	}

	// Initialize logging
	if err := log.Init(cfg.LogFile, cfg.Daemon); err != nil {
		fmt.Fprintf(os.Stderr, "Failed to init logging: %v\n", err)
		os.Exit(1)
	}
	defer log.Close()

	log.Infof("NexTunnel Tunnel-Agent %s starting (role: %s)", version, cfg.Role)
	log.Infof("Client name: %s", agent.BuildClientName)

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

	// Run based on role
	switch cfg.Role {
	case "home":
		ha := agent.NewHomeAgent(cfg)
		ha.Run(ctx)
	case "client":
		ca := agent.NewClientAgent(cfg)
		ca.Run(ctx)
	default:
		log.Errorf("Unknown role: %s (expected 'home' or 'client')", cfg.Role)
		os.Exit(1)
	}

	log.Infof("Tunnel-Agent stopped.")
}
