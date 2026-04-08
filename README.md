# Go Channels: Buffered vs Unbuffered

Benchmarking Go channels in a multi-producer, multi-consumer setup to figure out when buffered channels actually help and when they don't.

## Setup

- Multiple producers and consumers (1, 4, 16 of each) sharing a single channel
- Payload sizes: 64B, 1KB, 32KB structs, and 32KB via pointer
- Buffer sizes: 0 (unbuffered), 1, 50, 100, 500, 1000
- 5 iterations per config with a warmup run, GC between runs

```
go run main.go > results.csv
```

## Results

### Buffered is ~3x faster for small payloads — but only up to a point

For a 64-byte struct at 1P/1C, unbuffered does ~8.4M msgs/sec. A buffer of 100
bumps that to ~24.7M msgs/sec. Going past 100 doesn't help much. The big jump
happens between 0 and 50.

### For large structs, unbuffered is actually faster

Sending a 32KB struct through an unbuffered channel at
1P/1C does ~8.2M msgs/sec. With buffer=1 it drops to ~2.1M. With buffer=100,
down to ~1M. Buffer=1000 is the worst at ~706K msgs/sec.

Why: unbuffered channels copy directly from sender to receiver (1 copy). Buffered
channels copy into the ring buffer, then copy out (2 copies). At 32KB per message,
that double copy kills performance. Larger buffers also thrash the CPU cache —
a buffer of 1000 × 32KB = 32MB, way past L2.

### Send pointers, not fat structs

At 4P/4C with buffer=100, sending `*Large` (8-byte pointer) hits ~15.6M msgs/sec.
Sending `Large` (32KB value) does ~919K msgs/sec. That's a 17x difference just
by switching to a pointer.

### More goroutines = more contention, not more throughput

Small 64B unbuffered: 1P/1C does 8.4M msgs/sec, 4P/4C drops to 4.4M, 16P/16C
recovers to 5.9M. The channel has a single internal mutex, so piling on goroutines
makes them fight for it. 16P/16C partly recovers because the Go scheduler has more
goroutines to swap in when one blocks.

Buffering helps here too: at buf=100, 16P/16C reaches ~18.9M msgs/sec vs 5.9M  
unbuffered.

### Buffer size sweet spot

For small/medium payloads, buf=50 captures most of the gain. Going past 100 is
marginal. For large value types, any buffering makes things worse.

## Takeaways

- Default to buffered channels (50-100) for producer-consumer pipelines with  
small to medium messages.
- If your messages are large structs, either send pointers or use an unbuffered
channel. Buffering large values is actively harmful.
- Don't assume more goroutines = more throughput on a shared channel. The channel
lock becomes the bottleneck.

