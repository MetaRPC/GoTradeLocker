// The examples of the MetaRPC TradeLocker SDK, for demo accounts only. Run one with: go run ./examples quickstart
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/MetaRPC/GoTradeLocker/examples/demos"
	"github.com/MetaRPC/GoTradeLocker/tradelocker"
)

func main() {
	examples := map[string]func(context.Context, *tradelocker.TradeLockerAccount, io.Writer) error{
		"quickstart": demos.QuickStart,
		"lowlevel":   demos.LowLevel,
		"trading":    demos.Trading,
		"streaming": func(ctx context.Context, account *tradelocker.TradeLockerAccount, out io.Writer) error {
			return demos.Streaming(ctx, account, out, 30*time.Second)
		},
	}
	name := ""
	if len(os.Args) == 2 {
		name = os.Args[1]
	}
	run, found := examples[name]
	if !found {
		fmt.Fprintln(os.Stderr, "usage: go run ./examples quickstart|streaming|lowlevel|trading")
		os.Exit(2)
	}
	// Ctrl+C, SIGTERM and a closed terminal end ctx. The example then cleans up and disconnects. Without this Go would end the program at
	// once and skip every deferred call. It would also end it when the output is gone ("| head"), so that is turned off.
	// On Windows a closed window is a SIGTERM, and the system ends the program about 5 seconds later.
	signal.Ignore(syscall.SIGPIPE)
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	ctx, stop := context.WithCancelCause(context.Background())
	go func() {
		for received := range signals {
			if received == os.Interrupt {
				stop(context.Canceled)
			} else {
				stop(demos.ErrHardStop)
			}
		}
	}()
	err := demos.WithAccount(ctx, os.Stdin, os.Stdout, run)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
