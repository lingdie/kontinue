package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

const dir = "/sys/kernel/tracing/instances/kthandoff/"

func write(name, value string) {
	if e := os.WriteFile(dir+name, []byte(value), 0600); e != nil {
		panic(e)
	}
}
func cpu() int64 {
	var ts syscall.Timespec
	_, _, e := syscall.RawSyscall(syscall.SYS_CLOCK_GETTIME, 3, uintptr(unsafe.Pointer(&ts)), 0)
	if e != 0 {
		panic(e)
	}
	return ts.Nano()
}

//go:noinline
func work(x uint64) uint64 {
	for i := 0; i < 250000; i++ {
		x = x*6364136223846793005 + 1
		x ^= x >> 23
	}
	return x
}

type point struct {
	Start, CPU, Wall int64
	Result           uint64
}

func mark() { write("trace_marker", fmt.Sprintf("clock %d", time.Now().UnixNano())) }
func main() {
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		mode := in.Text()
		active := mode == "pulse"
		until := time.Now().Add(120 * time.Millisecond)
		if active {
			var wg sync.WaitGroup
			for i := 0; i < 10; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for time.Now().Before(until) {
						work(7)
					}
				}()
			}
			wg.Wait()
		} else if mode == "quiet" {
			time.Sleep(time.Until(until))
		} else if mode != "now" {
			panic("expected pulse, quiet or now")
		}
		write("trace", "\n")
		write("tracing_on", "1")
		mark()
		stop := make(chan struct{})
		done := make(chan []point)
		go func() {
			runtime.LockOSThread()
			defer runtime.UnlockOSThread()
			var pts []point
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			for {
				a := time.Now()
				c := cpu()
				x := work(7)
				delta := cpu() - c
				pts = append(pts, point{a.UnixNano(), delta, time.Since(a).Nanoseconds(), x})
				select {
				case <-stop:
					done <- pts
					return
				case <-ticker.C:
				}
			}
		}()
		fmt.Println("ready")
		if !in.Scan() {
			write("tracing_on", "0")
			return
		}
		close(stop)
		pts := <-done
		mark()
		write("tracing_on", "0")
		json.NewEncoder(os.Stdout).Encode(pts)
	}
}
