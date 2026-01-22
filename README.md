# Robust Key-Value Store

A fault-tolerant distributed key-value store implementation using the ABD algorithm variant for multi-writer multi-reader atomic registers.

## Project Overview

This project implements a distributed key-value store that ensures:
- **Safety**: Linearizability with respect to the sequential specification
- **Liveness**: Every operation invoked by a correct process eventually returns

The implementation uses Akka actors for message-passing between processes and handles up to `f < N/2` crash failures.

## Algorithm

The implementation follows a variant of the ABD algorithm:
- **Put operation**: Two-phase protocol (read-then-write) to ensure atomicity
- **Get operation**: Two-phase protocol (read-then-write-back) to prevent new-old inversion

Each process maintains:
- `localValue`: The locally stored value
- `localTS`: The locally stored timestamp
- `r`: Sequence number for read requests

## Building and Running

### Prerequisites
- Java 11 or higher
- Maven 3.6 or higher

### Build
```bash
mvn clean compile
```

### Run
```bash
mvn exec:java -Dexec.mainClass="KeyValueStoreMain"
```

The program will automatically run experiments for:
- N = 3, 10, 100 processes
- f = 1, 4, 49 failures (respectively)
- M = 3, 10, 100 operations per process

## Project Structure

```
src/main/java/
  ├── Process.java          # Actor class implementing the register protocol
  └── KeyValueStoreMain.java # Main class for experiments

src/main/resources/
  └── logback.xml           # Logging configuration
```

## Implementation Details

### Process Actor
- Handles `put(k, v)` and `get(k)` operations
- Manages message passing for read/write requests and acknowledgements
- Implements crash failure handling
- Logs operation invocations and completions with timing

### Main Class
- Creates N actors with all-to-all connectivity
- Randomly selects f processes to crash
- Sends launch messages to remaining processes
- Each process performs M put operations followed by M get operations
- Measures total computation time

## Testing

The implementation includes automatic testing for different configurations. For the N=3, M=3 case, you can verify linearizability by examining the logs.

## References

[1] H. Attiya, A. Bar-Noy, and D. Dolev. Sharing memory robustly in message passing systems. J. ACM, 42(2):124–142, Jan. 1995.
