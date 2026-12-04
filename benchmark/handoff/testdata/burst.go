// Run a bounded diagnostic workload before a benchmark wave. No sandbox,
// network or database access. The ready line follows completion of every loop.
package main

import (
	"bufio"
	"fmt"
	"os"
	"sync"
	"time"
)

//go:noinline
func work(x uint64) uint64 {
	for i := 0; i < 250000; i++ {
		x = x*6364136223846793005 + 1
		x ^= x >> 23
	}
	return x
}
func main() {
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		end := time.Now().Add(120 * time.Millisecond)
		switch in.Text() {
		case "pulse":
			var wg sync.WaitGroup
			for i := 0; i < 10; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for time.Now().Before(end) {
						work(7)
					}
				}()
			}
			wg.Wait()
		case "quiet":
			time.Sleep(time.Until(end))
		default:
			panic("expected quiet or pulse")
		}
		fmt.Println("ready")
	}
}
