# TradeLockerService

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

The middle layer: plain values and symbol names.

```go
service := tradelocker.NewTradeLockerService(account)
balance, err := service.Balance(ctx)
quote, err := service.Quote(ctx, "EURUSD") // quote.Bid, quote.Ask
positions, err := service.PositionsOf(ctx, "EURUSD")
```

| Method | What it does |
| :-- | :-- |
| `Balance(ctx)`, `Equity(ctx)` | decimal text, or `""` when not available |
| `Symbol(ctx, nameOrID)` | finds an instrument: exact name, else name in any case, else id; the list is kept per connection |
| `Quote(ctx, symbol)` | bid and ask |
| `Positions(ctx)`, `PositionsOf(ctx, symbol)` | open positions, all or of one symbol |
| `Order(ctx, OrderParams{...})` | places an order, sent exactly once |
| `WaitForResult(ctx, command)`, `WaitForResultWithin(ctx, command, timeout)` | waits for the final state of an answered trade, at most 45 seconds or the given time (up to 24 hours) |
| `ResolveOutcome(ctx, lost)`, `ResolveOutcomeWithin(ctx, lost, timeout)` | asks what became of a trade whose answer was lost |
| `FindPosition(ctx, command)` | the open position of a command, or nil |

In `OrderParams`, `Side` is `buy` or `sell`, `Type` is `market`, `limit` or `stop`, and `Quantity` is in units.
