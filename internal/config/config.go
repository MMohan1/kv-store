package config

import (
	"encoding/json"
	"fmt"
	"os"
)

// Config holds all configuration for the KV store
type Config struct {
	Server  ServerConfig  `json:"server"`
	Storage StorageConfig `json:"storage"`
	WAL     WALConfig     `json:"wal"`
}

// ServerConfig holds HTTP server configuration
type ServerConfig struct {
	Host string `json:"host"`
	Port int    `json:"port"`
}

// StorageConfig holds storage engine configuration
type StorageConfig struct {
	MemTableMaxSize          int    `json:"memtable_max_size"`
	MaxSSTablesBeforeCompact int    `json:"max_sstables_before_compact"`
	SSTablesToCompact        int    `json:"sstables_to_compact"`
	BloomFilterBaseSize      int    `json:"bloom_filter_base_size"`
	DataDir                  string `json:"data_dir"`
}

// WALConfig holds Write-Ahead Log configuration
type WALConfig struct {
	SyncOnEveryWrite bool `json:"sync_on_every_write"`
}

// DefaultConfig returns a configuration with default values
func DefaultConfig() *Config {
	return &Config{
		Server: ServerConfig{
			Host: "0.0.0.0",
			Port: 8080,
		},
		Storage: StorageConfig{
			MemTableMaxSize:          1000,
			MaxSSTablesBeforeCompact: 5,
			SSTablesToCompact:        3,
			BloomFilterBaseSize:      1024,
			DataDir:                  ".",
		},
		WAL: WALConfig{
			SyncOnEveryWrite: true,
		},
	}
}

// LoadConfig loads configuration from a JSON file
// If the file doesn't exist, returns default config
func LoadConfig(path string) (*Config, error) {
	// If no config file specified, use defaults
	if path == "" {
		return DefaultConfig(), nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			// File doesn't exist, create default config file
			cfg := DefaultConfig()
			if err := SaveConfig(path, cfg); err != nil {
				return nil, fmt.Errorf("failed to create default config: %w", err)
			}
			return cfg, nil
		}
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to parse config file: %w", err)
	}

	// Validate and apply defaults for missing fields
	cfg = validateAndSetDefaults(cfg)

	return &cfg, nil
}

// SaveConfig saves configuration to a JSON file
func SaveConfig(path string, cfg *Config) error {
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal config: %w", err)
	}

	if err := os.WriteFile(path, data, 0644); err != nil {
		return fmt.Errorf("failed to write config file: %w", err)
	}

	return nil
}

// validateAndSetDefaults ensures all fields have valid values
func validateAndSetDefaults(cfg Config) Config {
	defaults := DefaultConfig()

	// Server config
	if cfg.Server.Host == "" {
		cfg.Server.Host = defaults.Server.Host
	}
	if cfg.Server.Port <= 0 {
		cfg.Server.Port = defaults.Server.Port
	}

	// Storage config
	if cfg.Storage.MemTableMaxSize <= 0 {
		cfg.Storage.MemTableMaxSize = defaults.Storage.MemTableMaxSize
	}
	if cfg.Storage.MaxSSTablesBeforeCompact <= 0 {
		cfg.Storage.MaxSSTablesBeforeCompact = defaults.Storage.MaxSSTablesBeforeCompact
	}
	if cfg.Storage.SSTablesToCompact <= 0 {
		cfg.Storage.SSTablesToCompact = defaults.Storage.SSTablesToCompact
	}
	if cfg.Storage.BloomFilterBaseSize <= 0 {
		cfg.Storage.BloomFilterBaseSize = defaults.Storage.BloomFilterBaseSize
	}
	if cfg.Storage.DataDir == "" {
		cfg.Storage.DataDir = defaults.Storage.DataDir
	}

	return cfg
}

// GetAddress returns the server address as a string
func (c *Config) GetAddress() string {
	return fmt.Sprintf("%s:%d", c.Server.Host, c.Server.Port)
}
