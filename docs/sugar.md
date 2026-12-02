# TradeLockerSugar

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

The top layer: one line per trade. Quantities are units, not lots.

```go
sugar := tradelocker.NewTradeLockerSugar(service)
bought, err := sugar.BuyMarketAndWait(ctx, "EURUSD", "1000")
if err != nil {
	return err // see Trading safely
}
if bought.Position == nil {
	return errors.New("no position was found; one may be open: check at the broker")
}
command, err := sugar.Protect(ctx, bought.Position.GetId(), tradelocker.WithStopLoss("1.05"))
command, err = sugar.Close(ctx, bought.Position.GetId())
```

| Method | What it does |
| :-- | :-- |
| `BuyMarket`, `SellMarket` | `(ctx, symbol, units)` |
| `BuyMarketAndWait`, `SellMarketAndWait` | the same, then waits and finds the position with its real size |
| `BuyLimit`, `SellLimit`, `BuyStop`, `SellStop` | `(ctx, symbol, units, price)`, also `WithStopLoss`, `WithTakeProfit` |
| `Protect(ctx, positionID, ...)` | `WithStopLoss`, `WithTakeProfit` or both; a value left out is not changed |
| `ClearProtection(ctx, positionID, stopLoss, takeProfit)` | removes the stop loss, the take profit or both |
| `Close(ctx, positionID)` | reads the size of the position and closes all of it |
| `ClosePart(ctx, positionID, units)` | closes part of a position |
| `CloseAll(ctx)`, `CloseAllOf(ctx, symbol)` | closes positions one after another; one result per position, also with an error; stops after an unknown outcome |

Every trade also takes `WithRequestID`, except `CloseAll` and `CloseAllOf`.

A trade the broker refused is not an error. It comes back as a command in the state `REJECTED` with an `ErrorCode`.

Do not use `command.GetPositionId()` of a fresh answer: the answer may say only that the order was submitted. Use `BuyMarketAndWait`, or
`WaitForResult` and then `FindPosition`.
