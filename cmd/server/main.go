package main

import (
	"flag"
	"log"
	"net/http"
	"os"

	"kv-store/internal/api"
	"kv-store/internal/config"
	"kv-store/internal/storage"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)

	// Parse command line flags
	configPath := flag.String("config", "config.json", "Path to configuration file")
	flag.Parse()

	// Load configuration
	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	log.Printf("[CONFIG] Loaded configuration from %s", *configPath)

	// Create store with configuration
	storeConfig := storage.StorageConfig{
		MemTableMaxSize:          cfg.Storage.MemTableMaxSize,
		MaxSSTablesBeforeCompact: cfg.Storage.MaxSSTablesBeforeCompact,
		SSTablesToCompact:        cfg.Storage.SSTablesToCompact,
		BloomFilterBaseSize:      cfg.Storage.BloomFilterBaseSize,
		DataDir:                  cfg.Storage.DataDir,
		WALSyncOnEveryWrite:      cfg.WAL.SyncOnEveryWrite,
	}

	// Change to data directory if specified
	if cfg.Storage.DataDir != "." {
		if err := os.Chdir(cfg.Storage.DataDir); err != nil {
			log.Fatalf("Failed to change to data directory %s: %v", cfg.Storage.DataDir, err)
		}
		log.Printf("[CONFIG] Changed working directory to %s", cfg.Storage.DataDir)
	}

	store := storage.NewStoreWithConfig(storeConfig)
	handler := api.NewHandler(store)

	mux := http.NewServeMux()
	mux.HandleFunc("/put", handler.Put)
	mux.HandleFunc("/get", handler.Get)
	mux.HandleFunc("/delete", handler.Delete)
	mux.HandleFunc("/range", handler.Range)
	mux.HandleFunc("/batchPut", handler.BatchPut)

	address := cfg.GetAddress()
	log.Printf("[STARTUP] KV store running on %s", address)
	log.Fatal(http.ListenAndServe(
		address,
		api.LoggingMiddleware(mux),
	))
}
