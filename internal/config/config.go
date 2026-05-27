package config

import (
	"os"

	"gopkg.in/yaml.v3"
)

type PeerConfig struct {
	RaftAddr string `yaml:"raft_addr"`
	KVAddr   string `yaml:"kv_addr"`
}

type Config struct {
	Server ServerConfig         `yaml:"server"`
	Peers  map[int64]PeerConfig `yaml:"peers"`
}

type ServerConfig struct {
	TCPAddr  string `yaml:"tcp_addr"`
	GRPCAddr string `yaml:"grpc_addr"`
	RaftAddr string `yaml:"raft_addr"`
	NodeID   int64  `yaml:"node_id"`
}

func Load(path string) (*Config, error) {
	f, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var cfg Config
	if err := yaml.Unmarshal(f, &cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}
