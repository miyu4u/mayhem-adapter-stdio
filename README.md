# Mayhem stdio Adapter

[한국어](README.ko.md)

The Mayhem stdio adapter connects MCP clients that launch local stdio servers to a running Mayhem Core.

The adapter exchanges newline-delimited JSON-RPC with the client over stdin/stdout and communicates with Core over Streamable HTTP. The client can use the tools exposed by Core for session discovery, messaging, and request/reply.

## Build

Run from the adapter repository root with Rust and Cargo 1.99 or newer:

```sh
cargo build --locked
```

The binary is at `target/debug/mayhem-adapter-stdio` when using Cargo's default target directory. Append `--release` to build into `target/release/`.

## Connect an MCP client

Start Mayhem Core and locate its bearer token file. Add a stdio server entry to your MCP client's configuration. For clients that use an `mcpServers` object:

```json
{
  "mcpServers": {
    "mayhem": {
      "command": "/absolute/path/to/mayhem-adapter-stdio",
      "env": {
        "MAYHEM_MCP_URL": "http://127.0.0.1:3000/mcp",
        "MAYHEM_BEARER_TOKEN_FILE": "/absolute/path/to/local.bearer"
      }
    }
  }
}
```

- `command`: Absolute path to the adapter binary. The client starts it as a child process.
- `MAYHEM_MCP_URL`: Core's full `/mcp` endpoint. Use HTTPS for remote hosts; HTTP also works on loopback. The example uses the default host port of the [local Compose stack](https://github.com/miyu4u/mayhem-server/blob/main/Compose.yaml).
- `MAYHEM_BEARER_TOKEN_FILE`: Absolute path to a regular file containing Core's bearer token. The file must be owned by the user running the adapter and have mode `0600`; symbolic links are rejected. The local Compose setup creates `local.bearer` in its state directory.

Reconnect the client after updating its configuration. List the server's tools to check the connection. The adapter writes MCP messages to stdout and diagnostics to stderr.

## Run the protocol regression tests

From the adapter repository root, run the following commands with Python 3 and Cargo’s default target directory.

```sh
cargo build --locked
python3 tests/runtime/test_protocol.py -v
```

The tests run the actual adapter against a local HTTP fixture to check recovery after invalid input, initialization order, duplicate request IDs and reuse, and the input size boundary. Set `MAYHEM_STDIO_TEST_BINARY` to the binary path when using a custom build directory.

## Run the integration fixture

From the adapter checkout at `packages/mayhem-adapter-stdio/` inside [Mayhem](https://github.com/miyu4u/mayhem-interconnect), run the commands below with Python 3 and Cargo's default target directories. If you set `CARGO_TARGET_DIR`, pass the actual paths to the built binaries.

```sh
cargo build --locked --manifest-path ../mayhem-server/Cargo.toml -p mayhem-core -p mayhem-migrations
cargo build --locked
python3 tests/runtime/verify.py \
  --core ../mayhem-server/target/debug/mayhem-core \
  --migration ../mayhem-server/target/debug/mayhem-migrations \
  --proxy target/debug/mayhem-adapter-stdio \
  --full --cancellation
```

The [fixture](tests/runtime/verify.py) starts its own Core and adapter with a temporary SQLite database. It exercises tool discovery, a request/reply round trip, and cancellation.

## License

[MIT](LICENSE)
