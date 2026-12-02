# Trading safely

The code on this page is in fragments. They use these imports and the variables `ctx` and `account`, and `service` and `sugar` on top of it:

```go
import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/MetaRPC/GoTradeLocker/tradelocker"
	pb "github.com/MetaRPC/GoTradeLocker/package"
)
```

The five trading calls are `OrderSend`, `OrderCancel`, `OrderModify`, `PositionClose` and `PositionModify`.
**The SDK sends each of them exactly once.** Sending an order twice could open two positions.
gRPC's own retries are turned off too. Do not put a retry around a trading call. That includes gRPC middleware and retry libraries.

## Send, wait, find the position, protect, close

```go
sugar := tradelocker.NewTradeLockerSugar(tradelocker.NewTradeLockerService(account))
bought, err := sugar.BuyMarketAndWait(ctx, "EURUSD", "1000") // sends once, waits, looks for the position
if err != nil {
	return err // "When the answer is lost" below
}
if bought.Position == nil {
	return errors.New("no position was found; one may be open: check at the broker")
}
if bought.Existed || bought.Filled == "" {
	return errors.New("this position is not only from this order") // see "Accounts that net positions"
}
fmt.Println("really open:", bought.Position.GetQuantity().GetValue())
_, err = sugar.Protect(ctx, bought.Position.GetId(), tradelocker.WithStopLoss("1.05"))
closing, err := sugar.ClosePart(ctx, bought.Position.GetId(), bought.Filled) // only what this order bought
if err == nil {
	closing, err = sugar.Service().WaitForResult(ctx, closing)
}
left, err := sugar.Service().FindPosition(ctx, &pb.Command{PositionId: bought.Position.GetId()}) // nil: it is closed
```

## Accounts that net positions

Some accounts keep one position per symbol. An order then changes the position you already have: larger, smaller, or turned around.
`MarketResult.Existed` is true then. `MarketResult.OlderChanged` lists positions, as they were before, that are gone or smaller now. `MarketResult.Filled` is how many units this order added, or `""` when that cannot be told, for example
when the order worked against the position or more units came than were ordered. Do not set a stop loss on such a position or close all of it unless you mean the older part too.
The example stops before it buys when the symbol already has a position.

## Whose position is it

Only the position id the broker gave the command proves it. Without an id `MarketResult.Position` is nil, and `MarketResult.Candidates` lists
the positions that are new or changed. They can belong to another program or person, also when the size is the same. Do not change or close
them because of this order.

## Stopping

Cancel the context. A stop is never swallowed: `CloseAll`, `BuyMarketAndWait` and `WaitForResult` return an error together with what they
know, and no further trade is sent with that context. After the order was sent the error of `BuyMarketAndWait` is always a
`*TradeOutcomeUnknownError` with the request id, also when the account object was closed or a later read failed.

The [trading example](https://github.com/MetaRPC/GoTradeLocker/blob/main/examples/demos/trading.go) does this with every error handled.

## Command states

| State | Meaning | What to do |
| :-- | :-- | :-- |
| `ACCEPTED`, `DISPATCHING` | the service has it, the broker not yet | `WaitForResult` |
| `SUBMITTED` | the broker got it. It is not done. A limit or stop order stays in this state while it waits at the broker | `WaitForResult` |
| `COMPLETED` | the broker processed it. **It does not mean filled in full**: the order can be filled in part or cancelled by the broker | look at the position and its size |
| `REJECTED` | refused, see `ErrorCode` | nothing was executed |
| `EXPIRED_BEFORE_DISPATCH` | never sent to the broker | nothing was executed |
| `EXECUTION_UNKNOWN` | nobody knows; neither success nor failure | `WaitForResult`, then check positions and orders |

`WaitForResult` asks for at most 45 seconds and only reads. When the time is over it returns the last state, whatever it is.
`COMPLETED`, `REJECTED` and `EXPIRED_BEFORE_DISPATCH` are final.

TradeLocker answers every accepted trade with `SUBMITTED`. `OrderSend` has an order id then, but no position id.

## When the answer is lost

The network can fail after the order was sent. Then nobody knows yet whether it was executed. The SDK returns `*TradeOutcomeUnknownError`:

```go
command, err := sugar.BuyMarket(ctx, "EURUSD", "1000")
var lost *tradelocker.TradeOutcomeUnknownError
if errors.As(err, &lost) {
	command, err = service.ResolveOutcome(ctx, lost) // only reads, never sends the order again
	if errors.Is(err, tradelocker.ErrNoRecord) {
		// no record on the connection the trade was sent on. That does not prove that nothing happened: check the positions.
	}
}
```

`ResolveOutcome` waits like `WaitForResult`, on the connection the trade was sent on. If the service cannot be reached in time it returns the
lost trade again. When one request id was used on several connections and you do not say which, the code is `AMBIGUOUS_REQUEST_ID`: name
the connection with `account.OnConnection(ctx, id)`. A command returned by the SDK knows its own connection; a copy of it does not.
`lost.Operation`, `lost.ClientRequestID` and `lost.ConnectionID` name the trade. Save them, and `NewTradeOutcomeUnknown` makes
the error again after a restart. When your own context has ended, give `ResolveOutcome` a new one.

You get this error after the statuses `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `UNKNOWN`, `INTERNAL` and `CANCELLED`, after an answer without a command,
and whenever the status did not come from the service itself (a reset stream, a page of a proxy).
You also get it when you cancel the context, or when its time is over, while the order is on its way.
`errors.Is(err, context.Canceled)` is false then, so code that ignores cancelled calls does not ignore a lost trade.
When the context had ended before the order was sent, you get an ordinary error: nothing was sent.

## Closing everything

`CloseAll` returns one `CloseResult` per position, also when it returns an error. It goes on after a refusal. It stops after a close whose
outcome is not known; the positions after that have `Attempted == false`. When you stop it, the error says "cancelled" only if every close that
was sent has a final answer. Otherwise it is a `*TradeOutcomeUnknownError` with the request id of the first close that has none.

## Request ids

Every trade carries a client request id of 8 to 100 characters (`A-Z a-z 0-9 _ -`). The SDK makes one when you give none.
Every error of a trading call has it in `ClientRequestID`. It protects only on one connection: the same id on another connection is
another trade.
