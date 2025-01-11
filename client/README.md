# client

- Low level implementation of a client that disassembles, sends and reassembles data 

## Features

- Assembling and disassembling of fragments, cached messages are cleared after an acknowledgment is received to avoid memory waste
- A score is assigned to every drone to avoid using "unreliable" drones when creating routes

## Building

```
cd rust-roveri-client/client
cargo build
```
