package main

import (
	"KVServer/internal/config"
	"KVServer/internal/node"
	"flag"
	"log"
)

func main() {
	configPath := flag.String("config", "configs/server.yaml", "config file path")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("load config failed: %v", err)
	}

	n, err := node.NewNode(cfg)
	if err != nil {
		log.Fatalf("init node failed: %v", err)
	}

	if err := n.Start(); err != nil {
		log.Fatalf("node start failed: %v", err)
	}
}
