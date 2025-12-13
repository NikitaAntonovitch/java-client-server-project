# Project Documentation: Proxy Network for Data Aggregation

**Student**: [Your Name/ID]
**Date**: 2025-12-08

## 1. Introduction
This project implements a Proxy application that aggregates Key-Value pair services from multiple TCP and UDP servers. It allows clients to access keys transparently without knowing the specific server holding the data, and bridges the gap between TCP and UDP protocols.

## 2. Implementation Details
The solution is written in Java 8 and consists of the following components:
- **Proxy.java**: The main entry point. It manages a `RoutingTable` mapping keys to specific `Connectors`. It listens on both TCP and UDP ports.
- **Connectors**:
    - `TCPConnector`: Manages a persistent connection to a downstream TCP node. Implements keep-alive validation and auto-reconnect.
    - `UDPConnector`: Sends stateless datagrams. Appends a newline to requests to ensure compatibility with `Scanner`-based servers.

### Features
- **Multiprotocol Support**: Accepts requests via TCP or UDP and forwards them to servers via their respective protocols.
- **Aggregated Directory**: `GET NAMES` returns a union of all keys available in the network.
- **Cycle Detection**: Prevents infinite loops during recursive discovery.
- **Fault Tolerance**: Retries failed TCP key lookups and refreshes the routing table on misses.

## 3. Protocol Description

### Client-Proxy / Proxy-Server (Standard)
The standard textual protocol is preserved:
- `GET NAMES`: Returns list of keys `OK <n> <key1> ...`
- `GET VALUE <key>`: Returns `OK <value>` or `NA`
- `SET <key> <value>`: Returns `OK` or `NA`
- `QUIT`: Terminates connection/server.

### Proxy-Proxy Extensions
To handle network topologies (trees, cycles), we introduced an internal command:

#### `PNAMES <uuid>`
- **Purpose**: Propagates a discovery request with a unique identifier to prevent cycles.
- **Behavior**:
    1. Proxy receives `PNAMES <uuid>`.
    2. Checks if `<uuid>` is in `processedUuids` set.
    3. If seen: Returns `OK 0` (stops recursion).
    4. If new: Adds `<uuid>` to set.
    5. Forwards `PNAMES <uuid>` to all neighbors.
        - If neighbor replies with `NA` (Standard Server), Proxy retries with `GET NAMES`.
    6. Aggregates all received keys and returns them.

## 4. Compilation and Usage
**Compile**:
```bash
javac *.java
```

**Run Proxy**:
```bash
java Proxy -port <port> -server <address> <port> ...
```

**Example**:
```bash
java Proxy -port 8000 -server localhost 9001 -server localhost 9002
```

## 5. Challenges and Solutions
- **UDP Parsing**: The provided `UDPServer` used `Scanner` on a zero-filled buffer. This caused "token merging" if the request didn't differ from the zeros (e.g., no delimiter).
    - *Fix*: `UDPConnector` appends a newline `\n` to every request, forcing the server's `Scanner` to recognize the end of the token.
- **Cycle Handling**: Infinite recursion in mesh networks.
    - *Fix*: Implemented `PNAMES` with UUID tracking.

## 6. Project Structure
- `Proxy.java`
- `Connector.java`
- `TCPConnector.java`
- `UDPConnector.java`
