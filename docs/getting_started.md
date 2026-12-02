# Getting started

## Install

Go 1.26 or newer. In a folder of your own:

```bash
go mod init mybot
go get github.com/MetaRPC/GoTradeLocker/tradelocker@latest
```

```go
import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/MetaRPC/GoTradeLocker/tradelocker"
	pb "github.com/MetaRPC/GoTradeLocker/package" // the generated messages
)
```

Both are packages of one Go module, so you need nothing else.

## API key

Get a key at [mrpc.pro/my](https://mrpc.pro/my). Pass it as `Options.APIKey`, or set the environment variable `MRPC_API_KEY`.
Without a key the SDK sends `TRIAL`, and `account.IsTrial()` is true.

!!! warning "Trial"
    A trial lasts about 15 minutes and allows 3 connections per sign-in. The service chooses the connection ids: always use `account.ID()`.
    Never trade unattended with it: when it ends you cannot reach your positions through it.

```go
account, err := tradelocker.NewTradeLockerAccount(tradelocker.Options{})
if err != nil {
	return err
}
defer account.Close()
defer func() { // runs before Close: an open connection is billed
	if failed, err := account.DisconnectAll(ctx); err != nil {
		log.Println(len(failed), "connection(s) may still be open and billed:", err)
	}
}()
```

## Ctrl+C

A Go program ends at once, and skips every `defer`, so that nothing is disconnected, when it

* gets Ctrl+C or SIGTERM,
* loses its terminal (SIGHUP), or writes to an output that is gone (SIGPIPE, for example after `| head`),
* panics in any goroutine that does not recover.

Turn the signals into the end of a context, and leave your functions normally:

```go
signal.Ignore(syscall.SIGPIPE)
ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
defer stop() // before the deferred DisconnectAll, so that it runs after it
```

Deferred calls run in reverse order. Call `stop` after `DisconnectAll`: else a second Ctrl+C ends the program before it has disconnected.

`os.Exit` and `log.Fatal` skip deferred calls too: call them only in `main`, after everything else has returned.
`Disconnect` and `DisconnectAll` work for up to 10 seconds also when `ctx` has already ended. A killed process can clean up nothing.

On Windows a closed window is a SIGTERM, and the system ends the program about 5 seconds later. Print your warnings first, then
send the close, and disconnect when it was answered or 2 seconds after it was sent. A Disconnect that overtakes a close makes the service
refuse the close.

## Sign in

```go
_, err := account.AuthenticateWithPassword(ctx, email, password, server)
```

The password is sent once and the SDK does not keep it.

## Choose an account and connect

`account.Accounts()` lists the accounts of this sign-in. It can be empty. Show them and let the user choose one; refuse live accounts.

```go
for _, a := range account.Accounts() {
	fmt.Println(a.GetAccountNumber(), a.GetName(), a.GetCurrency(), "live:", a.GetLive())
}
_, err := account.Connect(ctx, chosen.GetAccountId())
```

`Connect` sets `account.ID()`, the connection id. Every later call sends it. Keep it private.

* The SDK makes a new id for every `Connect`. Give your own GUID as `Options.ID` to use the same connection id on every run.
* `Connect` and the sign-in calls are never repeated by the SDK. When the answer of `Connect` was lost, call it again for the same
  account: it repeats the same id, so no second connection is opened. Until then the id stays in `ConnectionIDs()`: it may be open.
  The error has it in `ConnectionID`.
* When a connection is disconnected, or its id is used for another account, what was started on it ends with the code `CONNECTION_CLOSED`.
  That begins when such a `Connect` is sent, not when its answer arrives.
* After a restart with the same `Options.ID`, `ConnectByToken` checks whether the connection is still open. The id counts as used as soon as
  anything is sent with it, and `DisconnectAll` closes it.
* When you stop `Connect` by ending its context, the call goes on in the background, because the service may open the connection all the
  same. `Disconnect` and `DisconnectAll` wait for it. After an unclear `Connect`, "not found" counts as closed only after 5 seconds.
* A GUID may be written in upper case and without dashes. The SDK uses lower case with dashes, like the service. Request ids stay as they are.
* Connecting again does not close the earlier connection. `account.ConnectionIDs()` lists all that are open, and each is billed.
* A call, a stream or a helper stays on the connection that was current when it started.
  `account.OnConnection(ctx, id)` makes every call with that context use another connection.

## First read

```go
summary, err := account.AccountSummary(ctx)
if err != nil {
	return err
}
balance, err := tradelocker.Text(summary.GetBalance())
fmt.Println(balance, summary.GetCurrency())
err = account.Disconnect(ctx)
```

`Disconnect` closes the current connection and ends its billing. `DisconnectID` closes another one. `DisconnectAll` closes all of them,
goes on after an error, counts a connection the service does not know as closed, and returns the ids that could not be closed.
Open positions and orders stay at the broker.
