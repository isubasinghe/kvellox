# Kvellox

Kvellox is a Rust prototype of a key-value storage engine for Linux.
It is inspired by kvell by Blepers at the University of Sydney, where the name comes from. 

The project is incomplete. Request handling and the write path still need work.
The command-line program does not yet operate a database.

The code includes these components:

- An `io_uring` engine for asynchronous file reads and writes.
- Slab files with 4 KiB pages and direct I/O.
- A memory pool with buffers registered for I/O.
- An S3-FIFO page cache with explicit page pins and a soft capacity limit.
- Ring buffers with one producer and one consumer for communication between threads.
- A Lean model of the intended storage protocol.

A page pin prevents cache eviction until the caller releases all its pin guards.
The cache can exceed its capacity while pins or dirty pages prevent eviction.

See [src/](src/) for the Rust code and [benches/](benches/) for queue benchmarks.
See [docs/slab_io_model.md](docs/slab_io_model.md) for the protocol model and its checks.
These checks do not prove that the Rust code is correct.
