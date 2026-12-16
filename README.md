# GoTradeLocker SDK: Go SDK for the MetaRPC TradeLocker API

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Read accounts, stream prices and trade on TradeLocker from Go. You talk to the MetaRPC cloud over gRPC, so you run no trading terminal.

> **Demo accounts only for now.** The production service currently accepts TradeLocker demo accounts, not live ones.

> **Money: an open connection is billed until you call `Disconnect`.** The first hour is the minimum. Closing your program does not stop it.
> `Connect` again does not close the earlier connection. Call `DisconnectAll` at the end; it returns the ids it could not close.
>
> **Ctrl+C:** a Go program that gets Ctrl+C or SIGTERM, whose terminal is closed, or whose output pipe breaks (`| head`) ends at once and
> skips every `defer`, so nothing is disconnected. A panic in another goroutine does the same. Use `signal.NotifyContext`, as below. The examples do: on Ctrl+C they do not buy any more, or try once to close what they bought, and then disconnect.
> They print a warning if a position or connection may still be open. A killed process can do none of that.
>
> **Closed window, SIGTERM:** Windows ends a program about 5 seconds after its window was closed. The trading example then prints the warnings first, sends
> the close, and disconnects when the close was answered or 2 seconds after it was sent, all in about 4 seconds. A slow network or broker can need longer, so check your account after that.

> **Trial:** without an API key the key `TRIAL` is used. It lasts about 15 minutes and allows 3 connections per sign-in. Never trade unattended with it.

**Test decimal handling locally.** [Run the Go examples](tradelocker/example_decimal_test.go) with `go test ./tradelocker -run '^Example(Dec|Text)$'`. [Compare the two providers in 16 languages](https://github.com/MetaRPC/MetaRPC/tree/main/go-decimals). No credentials are required.

**Before you connect.** [Estimate the cost](https://mrpc.pro/tools/terminal-cost?lang=en&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=gotradelocker_en). Select **cTrader / TradeLocker**, set the number of connected accounts and enter zero copiers for an API-only estimate. [Preview the Go REST request](https://livecodes.io/?mode=result&config=https://raw.githubusercontent.com/MetaRPC/MetaRPC/0243b5b48ba2d9336d17efe451fc492f5b6d1d2a/request-lab/livecodes.json&htmlAttrs=data-lab%3D%22tl--go%22) without credentials. [Check the public TradeLocker REST contract](https://mrpc.pro/openapi/tl.json) or [run the Postman and Bruno checks](https://github.com/MetaRPC/MetaRPC/tree/main/api-clients). The SDK below uses gRPC.

<details>
<summary>Cost calculator in 16 languages</summary>

[English](https://mrpc.pro/tools/terminal-cost?lang=en&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=gotradelocker_en) · [Español](https://mrpc.pro/tools/terminal-cost?lang=es&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=gotradelocker_es) · [Português](https://mrpc.pro/tools/terminal-cost?lang=pt&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=gotradelocker_pt) · [Français](https://mrpc.pro/tools/terminal-cost?lang=fr&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=gotradelocker_fr) · [Русский](https://mrpc.pro/tools/terminal-cost?lang=ru&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=gotradelocker_ru) · [中文](https://mrpc.pro/tools/terminal-cost?lang=zh&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=gotradelocker_zh) · [日本語](https://mrpc.pro/tools/terminal-cost?lang=ja&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=gotradelocker_ja) · [한국어](https://mrpc.pro/tools/terminal-cost?lang=ko&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=gotradelocker_ko) · [العربية](https://mrpc.pro/tools/terminal-cost?lang=ar&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=gotradelocker_ar) · [हिन्दी](https://mrpc.pro/tools/terminal-cost?lang=hi&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=gotradelocker_hi) · [Bahasa Indonesia](https://mrpc.pro/tools/terminal-cost?lang=id&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=gotradelocker_id) · [Türkçe](https://mrpc.pro/tools/terminal-cost?lang=tr&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=gotradelocker_tr) · [Tiếng Việt](https://mrpc.pro/tools/terminal-cost?lang=vi&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=gotradelocker_vi) · [ไทย](https://mrpc.pro/tools/terminal-cost?lang=th&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=gotradelocker_th) · [বাংলা](https://mrpc.pro/tools/terminal-cost?lang=bn&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=gotradelocker_bn) · [اردو](https://mrpc.pro/tools/terminal-cost?lang=ur&utm_source=github&utm_medium=referral&utm_campaign=provider_sdk_setup&utm_content=gotradelocker_ur)

</details>

## Install

Go 1.26 or newer.

In a folder of your own:

```bash
go mod init mybot
go get github.com/MetaRPC/GoTradeLocker/tradelocker@latest
```

Save the quick start below as `main.go` and start it with `go run .`

The generated gRPC messages come with it, as `github.com/MetaRPC/GoTradeLocker/package`.

## Quick start

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/MetaRPC/GoTradeLocker/tradelocker"
)

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	// Get your API key at https://mrpc.pro/my and put it in the environment variable MRPC_API_KEY.
	account, err := tradelocker.NewTradeLockerAccount(tradelocker.Options{})
	if err != nil {
		return err
	}
	defer account.Close()
	var stop context.CancelFunc = func() {}
	defer func() { // an open connection is billed until it is disconnected; this works also after Ctrl+C
		defer stop() // last of all, so that a second Ctrl+C does not end the program before it has disconnected
		if ctx.Err() != nil {
			log.Println("Stopped. Disconnecting. If this is the last line, a connection may STILL BE OPEN AND BILLED.")
		}
		if failed, err := account.DisconnectAll(ctx); err != nil {
			log.Println(len(failed), "connection(s) may STILL BE OPEN AND BILLED:", err)
		}
	}()

	if _, err = account.AuthenticateWithPassword(ctx, os.Getenv("TRADELOCKER_EMAIL"), os.Getenv("TRADELOCKER_PASSWORD"), os.Getenv("TRADELOCKER_SERVER")); err != nil {
		return err
	}

	// Show the accounts and let the user choose a demo account.
	for _, a := range account.Accounts() {
		fmt.Println(a.GetAccountNumber(), a.GetName(), a.GetCurrency(), map[bool]string{true: "live", false: "demo"}[a.GetLive()])
	}
	fmt.Print("Account number: ")
	var number, id string
	fmt.Scanln(&number)
	for _, a := range account.Accounts() {
		if a.GetAccountNumber() == number && !a.GetLive() {
			id = a.GetAccountId()
		}
	}
	if id == "" {
		return fmt.Errorf("%q is not one of the demo accounts", number)
	}
	// From here on Ctrl+C, SIGTERM and a closed terminal end ctx instead of the program, so that the deferred DisconnectAll runs.
	signal.Ignore(syscall.SIGPIPE) // a broken output pipe must not end it either
	ctx, stop = signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	if _, err = account.Connect(ctx, id); err != nil {
		return err
	}

	summary, err := account.AccountSummary(ctx)
	if err != nil {
		return err
	}
	fmt.Println("balance:", summary.GetBalance().GetValue(), summary.GetCurrency()) // empty means not available, never zero
	return nil
}
```

Keep passwords and keys out of your source files.

## Examples

```bash
git clone https://github.com/MetaRPC/GoTradeLocker.git
cd GoTradeLocker
go run ./examples quickstart
```

| Example | What it does |
| :-- | :-- |
| [quickstart](examples/demos/quickstart.go) | reads the account and one price |
| [streaming](examples/demos/streaming.go) | prints live prices for 30 seconds |
| [lowlevel](examples/demos/low_level.go) | raw requests and replies |
| [trading](examples/demos/trading.go) | opens, protects and closes a small position, demo accounts only |

They ask which demo account to use, refuse live accounts and always disconnect. They read `MRPC_API_KEY` and
`TRADELOCKER_EMAIL`, `TRADELOCKER_PASSWORD`, `TRADELOCKER_SERVER`.

## Three layers

| Type | Use it for |
| :-- | :-- |
| `TradeLockerAccount` | every API call, one method each |
| `TradeLockerService` | plain values and symbol names |
| `TradeLockerSugar` | one-line trading: `BuyMarket`, `Protect`, `Close` |

## Good to know

- **Quantities are units, not lots.** One standard lot of EURUSD is 100000 units.
- **Numbers are decimal text**, for example `"1.10001"`. Bad text is refused before anything is sent. There is no `float64` version on purpose.
- **A missing value means "not available", never zero.** You then get an empty string.
- **A trading call is sent exactly once.** If its answer is lost you get `*TradeOutcomeUnknownError`. Call `ResolveOutcome` and check your positions. Do not send the order again blindly.
- **`SUBMITTED` is not done.** Call `WaitForResult`. **`COMPLETED` means processed, not filled in full.** `BuyMarketAndWait` also finds the position and its real size.
- `EXECUTION_UNKNOWN` is neither success nor failure. Check your positions.
- A trade the broker refused is not an error. It comes back as a command in the state `REJECTED` with an `ErrorCode`.
- TradeLocker answers an accepted trade with `SUBMITTED` and gives no position id at first. Use `WaitForResult` or `BuyMarketAndWait`.
- TradeLocker `History` usually returns only the current session of the broker. Look at `Coverage`.
- On an account that nets positions an order can change an older position. `BuyMarketAndWait` says whether the position existed before and how many units this order added.
- A position belongs to an order only if the broker says so by its position id. The same size proves nothing: it can be another trade's position.
- When your loop is slow, streams leave out older events: you get the newest price of each symbol and the newest list.
- A call or stream stays on the connection that was current when it started. A later `Connect` does not move it.
- Reads are retried up to twice when the service is briefly unavailable. Streams open again by themselves.
- Errors are `*APIError`. Its `Code` holds a stable reason such as `TERMINAL_INSTANCE_NOT_FOUND`.

More in [docs](docs/index.md).

## Tests

```bash
go test ./...
```

The tests use a fake service inside the test process. They send nothing to the outside network.

## Links

- REST console: https://tl.mrpc.pro/apiui
- Portal and API keys: https://mrpc.pro/my

## License

[MIT](LICENSE)
