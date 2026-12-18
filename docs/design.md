# Design notes

`marpul::RingBuffer<SlotBytes, Capacity>` is a bounded multi-producer /
single-consumer (MPSC) queue of fixed-size records. This document explains the
protocol, why each memory order was chosen, what is and is not guaranteed, and
how the implementation is tested.

## 1. Protocol

Every slot owns a sequence counter `seq`. For a ring of `Capacity` slots, the
slot at index `i` goes through this cycle, where `pos` is the global position
(0, 1, 2, ...) that maps to the slot (`pos & (Capacity-1) == i`):

| `seq` value | Meaning |
|---|---|
| `pos` | free: a producer holding position `pos` may write |
| `pos + 1` | published: the consumer holding position `pos` may read |
| `pos + Capacity` | free again for the next lap |

**Producer** (`publish`)
1. `pos = enqueue_pos.fetch_add(1)`: claims a position. This is the only point
   where producers contend with each other.
2. Wait until `slot.seq == pos` (the consumer has freed this slot for this lap).
3. Copy the payload and its size into the slot.
4. `slot.seq.store(pos + 1, release)`: publishes.

**Consumer** (`consume_one`)
1. `pos = dequeue_pos` (only the consumer touches it).
2. If `slot.seq != pos + 1`, nothing is ready: return false.
3. Run the handler on the slot's payload.
4. `slot.seq.store(pos + Capacity, release)`: frees the slot for the next lap.
5. Advance `dequeue_pos`.

Because positions are handed out by a single `fetch_add` and the consumer reads
positions in order, the consumer sees records in claim order. A single producer's
records are therefore always delivered in the order it published them.

## 2. Memory orders

| Operation | Order | Why |
|---|---|---|
| `enqueue_pos.fetch_add` | relaxed | Only needs atomicity to hand out unique positions. It carries no data, so it needs no ordering. |
| Producer reads `slot.seq` while waiting | acquire | Pairs with the consumer's release in step 4 above. Guarantees the consumer has finished reading the old payload before the producer overwrites it. |
| Producer `slot.seq.store(pos+1)` | release | Makes the payload and size writes visible to whoever acquires this value. |
| Consumer reads `slot.seq` | acquire | Pairs with the producer's release. Guarantees the payload is fully written before the handler reads it. |
| Consumer `slot.seq.store(pos+Capacity)` | release | Orders the handler's reads of the payload before the slot is reusable. |
| `dequeue_pos` load/store | relaxed | Single consumer: no other thread reads it for correctness. `approx_fill()` reads it only for monitoring. |
| statistics counters | relaxed | Monitoring only. |

These choices are validated by mutation testing, described in section 6.

## 3. False sharing

* The sequence counter of each slot is on its own cache line, separate from the
  payload bytes. Otherwise the consumer's write to `seq` (freeing a slot) and a
  producer's write to the payload bytes would bounce the same line between cores.
* `enqueue_pos` (written by producers) and `dequeue_pos` (written by the consumer)
  are on separate cache lines.
* The statistics counters `published_`, `consumed_` and `stalls_` each have their
  own cache line. Before version 0.2 they were adjacent, so the consumer's counter
  update invalidated the line producers were writing.

The size of these effects depends on the machine. The repository does not claim
a number for them; measure with `scripts/run_benchmarks.sh` on your target host.

## 4. Backpressure policy

When the ring is full, `publish()` waits instead of dropping or overwriting. For
the first 1,024 iterations it spins with a CPU relax instruction (`pause` on x86,
`yield` on ARM); after that it calls `std::this_thread::yield()` so that, on a
machine with fewer cores than runnable threads, the consumer can actually run.
`stalls()` counts the times a producer waited more than 100,000 iterations, so a
monitor can detect a slow consumer.

`publish()` returns `false` (and claims nothing) if `size` is 0 or larger than the
slot. This is checked in release builds too, because an oversized `memcpy` would
corrupt the neighbouring slot. (Before v0.2 this was only an `assert`.)

## 5. Guarantees and non-guarantees

Guaranteed (and tested):
* No record is lost or duplicated.
* Records from one producer arrive in the order that producer published them.
* Payloads are never torn: the consumer sees exactly the bytes that were published.
* `published() == consumed()` once the ring is drained.

Not guaranteed:
* **It is not lock-free in the strict progress-guarantee sense.** There are no
  mutexes, but a producer that is descheduled after claiming a position and before
  publishing it blocks the consumer at that slot, and a stalled consumer blocks
  producers once the ring is full. "Mutex-free, atomics-based" is the accurate
  description. This matches the well-known behaviour of Vyukov-style bounded queues.
* Only one consumer thread is supported. Multiple consumers would need a different scheme.
* There is no non-blocking `try_publish`: a producer claims its position before it
  can know whether the slot is free.
* Global ordering across different producers is claim order, which is not
  necessarily the order in which their application events happened.

## 6. How it is tested

`tests/ring_buffer_test.cpp` has unit tests (empty ring, FIFO across many laps,
variable sizes, invalid sizes, drain on stop) and multi-producer stress tests
(1 to 8 producers; capacities 8, 1,024 and 65,536). Each record carries a producer
id, a sequence number and a checksum. The consumer verifies that every producer's
sequence arrives gap-free and in order, that checksums match, and that the counters
agree.

CI runs the suite under GCC and Clang in Release, and under ThreadSanitizer and
AddressSanitizer + UBSan.

**Mutation testing (run manually on 18 Dec 2026).** To check that the tests can
actually detect bugs, six deliberate defects were injected into `ring_buffer.hpp`
one at a time and the suite was run under ThreadSanitizer:

| Injected bug | Result |
|---|---|
| producer publish store: release to relaxed | caught (data race) |
| consumer sequence load: acquire to relaxed | caught (data race) |
| slot-free store: release to relaxed | caught (data race) |
| producer wait load: acquire to relaxed | caught (data race) |
| producer never waits for a free slot | caught (hang/timeout) |
| slot freed with `pos + 1` instead of `pos + Capacity` | caught (hang/timeout) |

Note that the memory-order defects are only visible under ThreadSanitizer: x86's
strong memory model hides them at runtime, which is why the TSan job in CI matters.

## 7. Known limitations and ideas

* The statistics counters add two extra atomic read-modify-write operations to the
  hot path (one by producers, one by the consumer). Per-thread or sharded counters,
  or compiling them out, would reduce contention. Measure before and after.
* Benchmarks must be run on real multi-core hardware. On a single core, threads
  time-slice and contention effects do not appear.
* The ring buffer allocates with `aligned_alloc` and does not use huge pages.
