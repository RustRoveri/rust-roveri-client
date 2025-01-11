# rust-roveri-client

Implementation of the client application for the Advanced Programming class course of UniTrento 2024/2025

The project is subdivided into three crates:

- `client/`: The low level implementation of a client that disassembles, sends and reassembles data
- `browser/`: The GUI for the browser client, supports hypertext and image formats
- `chat/`: The GUI for the chat client, supports registration and direct messaging

## Building

```
git clone git@github.com:RustRoveri/rust-roveri-client
cd rust-roveri-client
cargo build
```
