# browser

The GUI for the browser client

## Features

- Supports the RRML (Rust Roveri Markup Language) text format
    - Titles with the syntax `# Title`
    - Hyperlinks with the syntax `[nodeid/contentname]` or just `[contentname]` allow for navigation in a graph like structure of web pages
- Supports multiple image formats
- Exposes previous and next buttons for revisiting the queries in the browsing history

## Building

First build the content

```
cd rust-roveri-client/content
./build.sh 2001_a_space_odissey_text/ 73
```

Then build the browser

```
cd rust-roveri-client/browser
cargo build
```
