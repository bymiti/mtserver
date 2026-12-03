// Package runtime hosts games. A game runs either as its own OS process,
// talking to the core over a Unix socket, or as a WASM module run inside the
// core by wazero. Both runtimes share one event and host-call contract.
package runtime
