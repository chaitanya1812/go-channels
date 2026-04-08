package main

import (
	"fmt"
	"sync"
	"testing"
)

// benchmarkChannel runs a multi-producer, multi-consumer benchmark
// using Go's testing.B for statistically rigorous measurements.
func benchmarkChannel[T any](b *testing.B, prods, cons, bufSize, totalMsgs int, newItem func() T) {
	for i := 0; i < b.N; i++ {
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

		for c := 0; c < cons; c++ {
			go func() {
				defer consWg.Done()
				for j := 0; j < msgsPerConsumer; j++ {
					<-ch
				}
			}()
		}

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
	}
}

// runMatrix generates sub-benchmarks across all producer/consumer/buffer combos.
func runMatrix[T any](b *testing.B, totalMsgs int, newItem func() T) {
	prodCons := [][2]int{
		{1, 1},
		{4, 4},
		{16, 4},
		{4, 16},
		{16, 16},
	}
	bufSizes := []int{0, 1, 50, 100, 500, 1000}

	for _, pc := range prodCons {
		prods, cons := pc[0], pc[1]
		for _, buf := range bufSizes {
			label := "Unbuf"
			if buf > 0 {
				label = fmt.Sprintf("Buf%d", buf)
			}
			msgs := roundMsgs(totalMsgs, prods, cons)
			name := fmt.Sprintf("P%d_C%d/%s/%dk", prods, cons, label, msgs/1000)
			b.Run(name, func(b *testing.B) {
				benchmarkChannel(b, prods, cons, buf, msgs, newItem)
			})
		}
	}
}

// --- Benchmarks by payload size ---

func BenchmarkSmall(b *testing.B) {
	runMatrix(b, 100_000, func() Small { return Small{} })
}

func BenchmarkMedium(b *testing.B) {
	runMatrix(b, 100_000, func() Medium { return Medium{} })
}

func BenchmarkLarge(b *testing.B) {
	runMatrix(b, 10_000, func() Large { return Large{} })
}

func BenchmarkLargePtr(b *testing.B) {
	runMatrix(b, 100_000, func() *Large { return &Large{} })
}
