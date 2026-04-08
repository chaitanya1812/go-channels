package main

import (
	"encoding/csv"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"sync"
	"time"
)

// Payload types — different sizes to benchmark channel copy overhead.
// Channels copy the value on send/receive, so struct size matters.
type Small struct{ Data [64]byte }    // 64 B
type Medium struct{ Data [1024]byte } // 1 KB
type Large struct{ Data [32768]byte } // 32 KB

// makeRunner creates a benchmark closure for a given payload type T.
// The returned function spins up the given number of producers and consumers,
// all sharing a single channel, and returns the wall-clock duration to pass
// all messages through.
func makeRunner[T any](newItem func() T) func(prods, cons, bufSize, totalMsgs int) time.Duration {
	return func(prods, cons, bufSize, totalMsgs int) time.Duration {
		var ch chan T
		if bufSize == 0 {
			ch = make(chan T)
		} else {
			ch = make(chan T, bufSize)
		}

		msgsPerProducer := totalMsgs / prods
		msgsPerConsumer := totalMsgs / cons
		item := newItem()

		var prodWg, consWg sync.WaitGroup
		consWg.Add(cons)
		prodWg.Add(prods)

		start := time.Now()

		// Launch consumers
		for c := 0; c < cons; c++ {
			go func() {
				defer consWg.Done()
				for j := 0; j < msgsPerConsumer; j++ {
					<-ch
				}
			}()
		}

		// Launch producers
		for p := 0; p < prods; p++ {
			go func() {
				defer prodWg.Done()
				for j := 0; j < msgsPerProducer; j++ {
					ch <- item
				}
			}()
		}

		prodWg.Wait()
		consWg.Wait()

		return time.Since(start)
	}
}

// roundMsgs rounds totalMsgs down to the nearest multiple of (prods * cons)
// so that work divides evenly across all goroutines.
func roundMsgs(totalMsgs, prods, cons int) int {
	lcm := prods * cons
	msgs := (totalMsgs / lcm) * lcm
	if msgs == 0 {
		msgs = lcm
	}
	return msgs
}

func main() {
	const iterations = 5

	fmt.Fprintf(os.Stderr, "Go Channel Benchmark — Buffered vs Unbuffered\n")
	fmt.Fprintf(os.Stderr, "GOMAXPROCS=%d  NumCPU=%d  Go=%s\n\n",
		runtime.GOMAXPROCS(0), runtime.NumCPU(), runtime.Version())

	// Create typed runners
	smallRunner := makeRunner(func() Small { return Small{} })
	mediumRunner := makeRunner(func() Medium { return Medium{} })
	largeRunner := makeRunner(func() Large { return Large{} })
	largePtrRunner := makeRunner(func() *Large { return &Large{} })

	type payloadDef struct {
		name   string
		bytes  int
		runner func(prods, cons, bufSize, totalMsgs int) time.Duration
		msgs   int
	}

	payloads := []payloadDef{
		{"Small_64B", 64, smallRunner, 100_000},
		{"Medium_1KB", 1024, mediumRunner, 100_000},
		{"Large_32KB", 32768, largeRunner, 10_000},
		{"LargePtr_8B", 8, largePtrRunner, 100_000},
	}

	producerCounts := []int{1, 4, 16}
	consumerCounts := []int{1, 4, 16}
	bufSizes := []int{0, 1, 50, 100, 500, 1000}

	// CSV writer — results go to stdout for easy piping
	w := csv.NewWriter(os.Stdout)
	defer w.Flush()

	w.Write([]string{
		"payload", "payload_bytes", "producers", "consumers",
		"buffer_size", "total_msgs", "iteration",
		"duration_ns", "duration_ms", "msgs_per_sec",
	})

	total := len(payloads) * len(producerCounts) * len(consumerCounts) * len(bufSizes)
	current := 0

	for _, p := range payloads {
		for _, prods := range producerCounts {
			for _, cons := range consumerCounts {
				for _, buf := range bufSizes {
					current++
					msgs := roundMsgs(p.msgs, prods, cons)

					fmt.Fprintf(os.Stderr, "[%d/%d] %-12s P=%-2d C=%-2d Buf=%-4d Msgs=%d\n",
						current, total, p.name, prods, cons, buf, msgs)

					// Warmup run (not recorded)
					runtime.GC()
					p.runner(prods, cons, buf, msgs)

					// Timed iterations
					for iter := 1; iter <= iterations; iter++ {
						runtime.GC()
						d := p.runner(prods, cons, buf, msgs)
						msgsPerSec := float64(msgs) / d.Seconds()

						w.Write([]string{
							p.name,
							strconv.Itoa(p.bytes),
							strconv.Itoa(prods),
							strconv.Itoa(cons),
							strconv.Itoa(buf),
							strconv.Itoa(msgs),
							strconv.Itoa(iter),
							strconv.FormatInt(d.Nanoseconds(), 10),
							fmt.Sprintf("%.2f", float64(d.Nanoseconds())/1e6),
							fmt.Sprintf("%.0f", msgsPerSec),
						})
					}
					w.Flush()
				}
			}
		}
	}

	fmt.Fprintln(os.Stderr, "\nDone! Results written to stdout as CSV.")
	fmt.Fprintln(os.Stderr, "Usage: go run main.go > results.csv")
}
