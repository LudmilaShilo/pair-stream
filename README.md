# PairStream

Scaling the two-sum pair-finding algorithm from a bounded array to an infinite data stream.

The core challenge: a naive hash map grows without bound and eventually exhausts memory. This repo explores an architecture that handles unbounded input using time-windowed storage, consistent hashing for horizontal scaling, and a Bloom filter cascade to minimize expensive lookups.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the full architectural design.
