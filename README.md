# HydraKV
## Design and Implementation of a Fault-Tolerant Distributed Key-Value Store

HydraKV is an educational distributed key-value storage system implemented in Go. It combines Log-Structured Merge (LSM) Tree storage, concurrent programming techniques, gRPC communication, and the Raft consensus algorithm.

The project demonstrates persistent storage, concurrent access, distributed replication, leader election, and recovery after node failure.

## 1. Objectives

- Implement a persistent key-value storage engine.
- Use MemTable, Write-Ahead Logging (WAL), and SSTables.
- Implement concurrent data structures using Go mutexes and goroutines.
- Enable client-server communication using gRPC.
- Implement Raft leader election and log replication.
- Demonstrate recovery after a node failure.
- Evaluate storage performance using Go benchmarks.

## 2. Technologies Used

| Technology | Purpose |
|---|---|
| Go | Main programming language |
| gRPC | Client-server and node communication |
| Protocol Buffers | RPC service definitions |
| LSM Tree | Storage architecture |
| WAL | Persistent write logging |
| Raft | Distributed consensus |
| Goroutines | Concurrent execution |
| Mutex / RWMutex | Thread safety |
| Go testing | Unit and integration testing |

## 3. System Architecture

HydraKV consists of three main layers:

### Storage Layer
- MemTable: maintains recently written data in memory.
- WAL: records storage operations for recovery.
- SSTable: stores sorted data on disk.
- LSM Store: coordinates writes, reads, flushing, deletion, and compaction.

### Concurrency Layer
- Concurrent Map: thread-safe map using RWMutex.
- Worker Pool: executes submitted tasks using worker goroutines.

### Distributed Layer
- gRPC Server and Client: provide remote key-value operations.
- Raft Nodes: manage leader election and replication.
- Persistent Raft State: stores term, vote, log, and commit information.
- State Machine: applies committed commands to the storage engine.

## 4. Raft Cluster

HydraKV uses three Raft nodes:

| Node | Port |
|---|---:|
| Node 1 | 50051 |
| Node 2 | 50052 |
| Node 3 | 50053 |

The cluster uses majority voting for leader election and log commitment.

In the demonstrated failover test:
1. Node 1 was the original leader.
2. Node 1 was stopped.
3. Node 3 became leader in term 57 with Node 2's vote.
4. A PUT operation was committed and applied on Node 2 and Node 3.
5. Node 1 restarted and caught up with the committed log.

All three nodes subsequently showed commit index 8 and last applied index 8.

## 5. Project Structure

```text
HydraKV/
├── api/
│   ├── hydrakv.proto
│   ├── hydrakv.pb.go
│   └── hydrakv_grpc.pb.go
├── benchmarks/
│   └── storage_benchmark_test.go
├── cmd/
│   ├── hydrakv/
│   ├── hydrakv-client/
│   └── hydrakv-server/
├── internal/
│   ├── concurrency/
│   ├── raft/
│   ├── server/
│   └── storage/
├── tests/
├── go.mod
└── README.md
```

## 6. Installation

Requirements:
- Go installed
- Linux or WSL environment

Clone the repository and enter the project directory:

```bash
git clone https://github.com/bheemacharlavishnupriya2309-blip/HydraKV.git
cd HydraKV
```

Download dependencies:

```bash
go mod tidy
```

## 7. Running HydraKV

Start each node in a separate terminal.

Terminal 1:

```bash
go run ./cmd/hydrakv-server -id 1 -port 50051
```

Terminal 2:

```bash
go run ./cmd/hydrakv-server -id 2 -port 50052
```

Terminal 3:

```bash
go run ./cmd/hydrakv-server -id 3 -port 50053
```

Start the client in another terminal:

```bash
go run ./cmd/hydrakv-client
```

Available client commands:

```text
PUT key value
GET key
DELETE key
EXIT
```

Example:

```text
PUT project hydraKV
GET project
DELETE project
```

A write sent to a follower may be rejected because this implementation does not forward client writes to the leader.

## 8. Testing

Run all tests:

```bash
go test ./...
```

Run tests with the Go race detector:

```bash
go test -race ./...
```

The project test suite passed both commands during development.

## 9. Performance Benchmarks

The following measurements were obtained on a 12th Gen Intel Core i5-12450H system.

| Operation | Measured time |
|---|---:|
| PUT | 15,438 ns/op |
| GET | 2,045,527 ns/op |
| DELETE | 11,059,607 ns/op |
| Concurrent PUT | 16,947 ns/op |

Run the benchmarks:

```bash
go test ./benchmarks -run '^$' -bench .
```

These are workload-specific measurements and may vary with hardware, storage, and benchmark conditions.

## 10. Operating System Concepts Demonstrated

- File I/O and disk persistence through WAL and SSTables.
- Memory management through the MemTable.
- Mutual exclusion using mutexes and RWMutex.
- Concurrent execution using goroutines.
- Task scheduling using a worker pool.
- Crash recovery through persistent logs and state.
- Distributed coordination through Raft consensus.

## 11. Current Limitations

HydraKV is an educational implementation, not a production-ready distributed database.

- Client writes are not automatically forwarded to the leader.
- Reads are served locally and may be stale on followers.
- The SSTable format is simplified.
- Benchmark results are initial measurements, not a comprehensive performance study.
- Network partitions and extensive fault-injection scenarios require further testing.

## 12. Conclusion

HydraKV demonstrates how storage engines, concurrent programming, network communication, and distributed consensus can be combined to build a fault-tolerant key-value store.

The project provides practical experience with operating system concepts such as file persistence, synchronization, concurrency, recovery, and distributed coordination.
