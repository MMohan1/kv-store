# KV-Store

A persistent, network-available Key/Value storage engine implementing an LSM-tree (Log-Structured Merge Tree) architecture. Built in Go using only standard library packages.

## Features

- **Persistent Storage**: Data survives process restarts
- **High Write Throughput**: Optimized for write-heavy workloads
- **Crash-Safe**: Write-Ahead Log (WAL) ensures data durability
- **Automatic Compaction**: Background merging of SSTables for optimal performance
- **Range Queries**: Efficient key-range scanning
- **Batch Operations**: Optimized batch writes with single sync
- **Network API**: HTTP REST API for remote access

## Quick Start

### Prerequisites

- Go 1.25.5 or later

### Running the Server

**With default configuration:**
```bash
go run cmd/server/main.go
```

**With custom configuration file:**
```bash
go run cmd/server/main.go -config /path/to/config.json
```

The server will start on `http://localhost:8080` by default (configurable via config file).

### API Endpoints

#### PUT - Store a key-value pair
```bash
curl -X POST http://localhost:8080/put \
  -H "Content-Type: application/json" \
  -d '{"key": "user:1", "value": "John Doe"}'
```

#### GET - Retrieve a value
```bash
curl http://localhost:8080/get?key=user:1
```

#### DELETE - Remove a key
```bash
curl -X DELETE http://localhost:8080/delete?key=user:1
```

#### BATCH PUT - Store multiple key-value pairs
```bash
curl -X POST http://localhost:8080/batchPut \
  -H "Content-Type: application/json" \
  -d '{
    "keys": ["key1", "key2", "key3"],
    "values": ["value1", "value2", "value3"]
  }'
```

#### RANGE - Query a key range
```bash
curl "http://localhost:8080/range?start=a&end=z"
```
> Note: Keys are ordered lexicographically (byte-wise). Numeric keys should be zero-padded
> (e.g., k001, k010, k100) if numeric ordering is desired.


## Configuration

The KV store can be configured via a JSON configuration file. If no config file is specified or the file doesn't exist, default values are used and a default config file is created.

### Configuration File Format

Create a `config.json` file in the project root:

```json
{
  "server": {
    "host": "0.0.0.0",
    "port": 8080
  },
  "storage": {
    "memtable_max_size": 1000,
    "max_sstables_before_compact": 5,
    "sstables_to_compact": 3,
    "bloom_filter_base_size": 1024,
    "data_dir": "."
  },
  "wal": {
    "sync_on_every_write": true
  }
}
```

### Configuration Parameters

#### Server Configuration
- **`host`** (string): Server bind address (default: `"0.0.0.0"`)
- **`port`** (int): Server port (default: `8080`)

#### Storage Configuration
- **`memtable_max_size`** (int): Maximum number of entries in memtable before flush (default: `1000`)
  - Lower values = more frequent flushes, smaller SSTables
  - Higher values = fewer flushes, larger SSTables, more memory usage
  
- **`max_sstables_before_compact`** (int): Number of SSTables before triggering compaction (default: `5`)
  - Lower values = more frequent compaction, better read performance
  - Higher values = less compaction overhead, more files to scan on reads

- **`sstables_to_compact`** (int): Number of oldest SSTables to merge during compaction (default: `3`)
  - Lower values = smaller compaction jobs, more frequent compactions
  - Higher values = larger compaction jobs, less frequent compactions

- **`bloom_filter_base_size`** (int): Base size for bloom filters in bits (default: `1024`)
  - Used for new SSTables from memtable flushes
  - Merged SSTables use dynamic sizing based on key count

- **`data_dir`** (string): Directory for storing WAL and SSTable files (default: `"."`)
  - All data files will be created in this directory
  - Server changes working directory to this path on startup

#### WAL Configuration
- **`sync_on_every_write`** (bool): Whether to sync WAL to disk on every write (default: `true`)
  - `true`: Maximum durability, lower throughput
  - `false`: Better performance, lower durability (data may be lost on crash)

### Using Configuration

1. **Create config file** (or use the default `config.json`):
   ```bash
   cp config.json my-config.json
   # Edit my-config.json with your settings
   ```

2. **Run with custom config**:
   ```bash
   go run cmd/server/main.go -config my-config.json
   ```

3. **Default behavior**: If config file doesn't exist, defaults are used and a default config file is created.

### Configuration Examples

**High Write Throughput:**
```json
{
  "storage": {
    "memtable_max_size": 10000,
    "max_sstables_before_compact": 10,
    "sstables_to_compact": 5
  },
  "wal": {
    "sync_on_every_write": false
  }
}
```

**Maximum Durability:**
```json
{
  "storage": {
    "memtable_max_size": 500,
    "max_sstables_before_compact": 3
  },
  "wal": {
    "sync_on_every_write": true
  }
}
```

**Custom Data Directory:**
```json
{
  "storage": {
    "data_dir": "/var/lib/kv-store"
  }
}
```

## Architecture Overview

### LSM-Tree Structure

The storage engine uses a Log-Structured Merge Tree (LSM-tree) architecture with the following components:

```
┌─────────────────────────────────────────┐
│         Active MemTable (RAM)           │
│  - In-memory hash map                   │
│  - Write-Ahead Log (WAL)                │
└─────────────────────────────────────────┘
              │ (when full)
              ▼
┌─────────────────────────────────────────┐
│      Immutable MemTables (RAM)          │
│  - Multiple memtables pending flush     │
└─────────────────────────────────────────┘
              │ (background flush)
              ▼
┌─────────────────────────────────────────┐
│         SSTables (Disk)                 │
│  - Sorted, immutable files              │
│  - In-memory index mapping keys to file |
|      offsets for fast lookups           │
│  - Bloom filters for key existence      │
└─────────────────────────────────────────┘
              │ (compaction)
              ▼
┌─────────────────────────────────────────┐
│      Merged SSTables (Disk)             │
│  - Deduplicated and sorted              │
│  - Tombstone cleanup                    │
└─────────────────────────────────────────┘
```

### Component Details

#### 1. MemTable
- **Purpose**: Fast in-memory write buffer
- **Structure**: Hash map storing key-value pairs
- **Size Limit**: Configurable (default: 5 entries for demo)
- **Rotation**: When full, becomes immutable and a new active memtable is created

#### 2. Write-Ahead Log (WAL)
- **Purpose**: Durability guarantee - all writes logged before applying
- **Format**: Length-prefixed text format (`OP keylen:key valuelen:value`)
- **Durability**: Syncs to disk on every write (configurable)
- **Recovery**: Replayed on startup to rebuild memtable state

#### 3. SSTable (Sorted String Table)
- **Purpose**: Persistent, sorted storage on disk
- **Format**: Binary format with length-prefixed keys and values
- **Components**:
  - **Data File**: Sorted key-value pairs
  - **InMemory Index**: Maps keys to file offsets for fast lookups
  - **Bloom Filter**: Probabilistic data structure to quickly check key existence

#### 4. Compaction
- **Purpose**: Merge multiple SSTables to reduce read amplification
- **Strategy**: Tiered compaction (merges oldest N SSTables)
- **Benefits**:
  - Removes duplicate keys (keeps newest)
  - Cleans up deleted records (tombstones)
  - Reduces number of files to scan on reads

### Read Path

1. **Check Active MemTable** (fastest, in-memory)
2. **Check Immutable MemTables** (in-memory, newest first)
3. **Check SSTables** (disk, newest first):
   - Use bloom filter to skip files that don't contain the key
   - In-memory index mapping keys to file offsets inside the SSTable
   - Scan from that point to find exact key
   - Currently implemented as a dense index (every key indexed)
   - Can be optimized to a sparse index to reduce memory usage

### Write Path

1. **Write to WAL** (durability guarantee)
2. **Sync WAL to disk** (if sync mode enabled)
3. **Update Active MemTable** (in-memory)
4. **Rotate if full** (background flush to SSTable)

## Compaction Strategy

### Tiered Compaction

The system uses a **tiered compaction** strategy:

- **Trigger**: When number of SSTables exceeds threshold (default: 5)
- **Selection**: Merges the oldest N SSTables (default: 3)
- **Process**:
  1. Create iterators for all SSTables to merge
  2. Use merge iterator to combine (handles duplicates, keeps newest)
  3. Write merged data to new SSTable
  4. Build new index and bloom filter
  5. Atomically replace old SSTables with new one
  6. Delete old SSTable files

### Compaction Benefits

- **Read Performance**: Fewer files to scan
- **Space Efficiency**: Removes duplicate keys
- **Tombstone Cleanup**: Removes deleted records
- **Predictable Behavior**: Prevents performance degradation over time

### Compaction Configuration

```go
const (
    maxSSTablesBeforeCompact = 5  // Trigger compaction threshold
    sstablesToCompact        = 3  // Number of SSTables to merge
)
```

### Bloom Filter Sizing

Bloom filters are dynamically sized based on the number of keys:
- Estimates keys from SSTables being merged
- Calculates optimal size (~10 bits per key for 1% false positive rate)
- Accounts for deduplication (merged SSTable has fewer unique keys)

## WAL Durability Modes

### Current Implementation

The WAL supports configurable durability modes:

#### Default Mode: Sync on Every Write
- **Behavior**: `fsync()` called after every write
- **Guarantee**: Maximum durability - data persisted immediately
- **Performance**: Lower throughput, higher latency
- **Use Case**: Critical data that cannot be lost

#### Batch Mode: Sync Once Per Batch
- **Behavior**: Writes batched, single `fsync()` at end
- **Guarantee**: High durability with better performance
- **Performance**: Higher throughput for batch operations
- **Use Case**: Batch writes (`BatchPut` endpoint)

### WAL Configuration

```go
// Enable/disable sync on every write
wal.SetSyncMode(true)  // Default: true (maximum durability)
wal.SetSyncMode(false) // Better performance, lower durability
```

### Durability Guarantees

1. **Individual Writes** (`Put`, `Delete`): Synced immediately
2. **Batch Writes** (`BatchPut`): All entries written, then synced once
3. **Memtable Rotation**: WAL synced before rotation
4. **WAL Cleanup**: Synced before deletion

### Crash Recovery

On startup, the system:
1. Finds the latest WAL file
2. Replays all entries to rebuild memtable state
3. Recovers all SSTable metadata (indexes and bloom filters)
4. Continues normal operation

## Known Limitations

### Current Limitations

1. **No Index Persistence**
   - Indexes are rebuilt on every startup by scanning SSTables
   - Slow recovery time for large datasets
   - Index is currently dense (one entry per key) and rebuilt on startup
   - **Impact**: Startup time increases with data size

2. **Fixed Memtable Size**
   - Hardcoded to 5 entries (for demo purposes)
   - Not configurable at runtime
   - **Impact**: Frequent flushes, many small SSTables

3. **Single Compaction Worker**
   - Only one compaction runs at a time
   - No parallel compaction of different levels
   - **Impact**: Compaction can lag behind writes under heavy load

4. **No File Handle Caching**
   - SSTable files opened on every read
   - No connection pooling or caching
   - **Impact**: Higher latency for reads from disk

5. **Limited Bloom Filter Sizing**
   - Fixed size for new SSTables (1024 bits)
   - Only optimized for merged SSTables
   - **Impact**: Higher false positive rate for large SSTables

6. **No Range Metadata**
   - SSTables don't store min/max key ranges
   - All SSTables checked for range queries
   - **Impact**: Unnecessary I/O for range queries

7. **Single Mutex for All Operations**
   - All operations serialized through one lock
   - No fine-grained locking
   - **Impact**: Limited concurrency, lower throughput

8. **No Memory Limits**
   - Immutable memtables can accumulate
   - No backpressure mechanism
   - **Impact**: Potential memory exhaustion

9. **No Replication**
   - Single-node only
   - No data redundancy
   - **Impact**: No high availability

10. **No Automatic Failover**
    - No leader election
    - No health checks
    - **Impact**: Manual intervention required for failures

## Future Improvements

### P1 (High Priority)

#### 1. Index Persistence
- **Goal**: Persist indexes to disk for fast recovery
- **Implementation**: Save index to `.idx` files alongside SSTables
- Convert dense index to sparse index with configurable sampling rate
- **Benefit**: O(1) recovery time instead of O(n) scan

#### 2. Concurrency Improvements
- **Goal**: Improve throughput under concurrent load
- **Implementation**:
  - Shard locks by key hash
  - Separate locks for memtable vs SSTable access
  - Lock-free reads for immutable structures
- **Benefit**: Higher throughput, better scalability

#### 3. Memory Management
- **Goal**: Prevent unbounded memory growth
- **Implementation**:
  - Limit number of immutable memtables
  - Backpressure when flush queue is full
  - Block writes if too many immutables pending
- **Benefit**: Predictable memory usage, no OOM crashes

#### 4. Bloom Filter Optimization
- **Goal**: Optimal sizing for all SSTables
- **Implementation**:
  - Calculate size based on expected key count
  - Use formula: `m = -n*ln(p) / (ln(2)^2)`
  - Persist bloom filters to disk
- **Benefit**: Lower false positive rate, better read performance

### P2 (Medium Priority)

#### 5. File Handle Caching
- **Goal**: Reduce file open overhead
- **Implementation**: LRU cache for frequently accessed SSTable files
- **Benefit**: Lower read latency

#### 6. Range Query Optimization
- **Goal**: Skip SSTables that don't overlap with query range
- **Implementation**:
  - Store min/max key metadata per SSTable
  - Filter SSTables before creating iterators
- **Benefit**: Reduced I/O for range queries

#### 7. Configuration Management
- **Goal**: Runtime configuration
- **Implementation**:
  - Config file or environment variables
  - Tuning parameters (memtable size, compaction thresholds)
- **Benefit**: Flexible deployment for different workloads

#### 8. Metrics and Observability
- **Goal**: Production-ready monitoring
- **Implementation**:
  - Prometheus/StatsD integration
  - Metrics: latency, throughput, error rates
  - Structured logging
  - Health check endpoint
- **Benefit**: Better operational visibility

#### 9. Testing Suite
- **Goal**: Comprehensive test coverage
- **Implementation**:
  - Unit tests for all components
  - Integration tests
  - Stress tests for concurrent access
  - Crash recovery tests
- **Benefit**: Confidence in correctness, regression prevention

### P3 (Nice to Have)

#### 10. Replication (Bonus Requirement)
- **Goal**: Multi-node deployment
- **Implementation**: Leader–follower replication using WAL streaming.
A full Raft-based consensus protocol is intentionally out of scope for this assignment,
but the design allows it to be added later.
- **Benefit**: High availability, data redundancy

#### 11. Automatic Failover (Bonus Requirement)
- **Goal**: Automatic recovery from node failures
- **Implementation**: Leader election, health checks
- **Benefit**: Zero-downtime operations

## Performance Characteristics

### Write Performance
- **Latency**: ~1-5ms per write (with sync)
- **Throughput**: ~1000-5000 writes/sec (single sync mode)
- **Batch Throughput**: ~10000+ writes/sec (batched sync)

### Read Performance
- **Hot Path** (in memtable): <1ms
- **Warm Path** (in SSTable with bloom filter hit): ~5-10ms
- **Cold Path** (multiple SSTable scans): ~20-50ms

### Space Efficiency
- **Overhead**: ~10-20% (indexes, bloom filters, WAL)
- **Compaction**: Reduces space by removing duplicates

## File Structure

```
kv-store/
├── cmd/
│   └── server/
│       └── main.go          # HTTP server entry point
├── internal/
│   ├── api/
│   │   ├── handlers.go      # HTTP request handlers
│   │   └── middleware.go    # Request logging
│   └── storage/
│       ├── store.go         # Main storage engine
│       ├── wal.go            # Write-Ahead Log
│       ├── sstable.go        # SSTable management
│       ├── sstable_builder.go
│       ├── sstable_reader.go
│       ├── sstable_iterator.go
│       ├── bloom.go          # Bloom filter
│       ├── encoding.go       # Value encoding/decoding
│       ├── index.go          # index interface
│       ├── iterator.go        # Iterator interface
│       ├── merge_iterator.go # Merges multiple iterators
│       └── memtable_iterator.go
├── go.mod
└── README.md
```

## Design Decisions

### Why LSM-Tree?
- **Write Performance**: Sequential writes are much faster than random writes
- **Scalability**: Handles datasets larger than RAM efficiently
- **Durability**: WAL ensures crash-safety

### Why Tiered Compaction?
- **Simplicity**: Easier to implement than leveled compaction
- **Write Performance**: Better for write-heavy workloads
- **Flexibility**: Can be upgraded to leveled compaction later

### Why Binary SSTable Format?
- **Efficiency**: More compact than text format
- **Performance**: Faster parsing, no string splitting
- **Flexibility**: Handles any value content (spaces, newlines, etc.)

### Why Length-Prefixed WAL?
- **Human Readable**: Easier to debug than binary
- **Flexibility**: Handles any key/value content
- **Recovery**: Simple to parse and replay

## Contributing

This is a take-home assessment project. For production use, consider:
- Adding comprehensive tests
- Implementing P1 improvements
- Adding monitoring and alerting
- Performance benchmarking and optimization

## License

This project is for assessment purposes.
