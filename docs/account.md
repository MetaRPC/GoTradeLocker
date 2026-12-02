# TradeLockerAccount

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

The low layer. One method per API call. Every method takes a `context.Context` first. Messages are in the package `pb`.

| Method | What it does |
| :-- | :-- |
| `AuthenticateWithPassword(ctx, email, password, server)` | signs in |
| `Authenticate(ctx, request)` | the raw sign-in call |
| `Connect(ctx, accountID)` | opens one account of the last sign-in; billed until `Disconnect` |
| `ConnectWithGrant(ctx, accountID, grantID)` | opens one account of a grant from an earlier run |
| `ConnectByToken(ctx)` | checks the connection |
| `Reconnect(ctx, force)` | repairs the broker link |
| `Disconnect(ctx)`, `DisconnectID(ctx, id)`, `DisconnectAll(ctx)` | closes the current connection, another one, or all of this object; works also after `ctx` has ended |
| `Close()` | closes the network channel only; the connection stays open and billed |
| `ID()`, `ConnectionIDs()`, `OnConnection(ctx, id)` | the current connection, all open ones, and how to use another one |
| `IsTrial()` | whether the key is `TRIAL` |
| `GetCapabilities(ctx)` | what the service supports; needs no connection |
| `AccountSummary(ctx)` | balance, equity, margin, profit |
| `OpenedOrders(ctx)` | open positions and pending orders |
| `History(ctx, request)` | deals; usually only the current session of the broker: look at `Coverage` and `HasMore`; `Limit` 1 to 1000 |
| `Journal(ctx)` | recent events and commands |
| `Symbols(ctx)` | all instruments |
| `SymbolInfo(ctx, symbolID)` | one instrument |
| `Quote(ctx, symbolID)` | bid and ask |
| `RequiredMargin(ctx, request)` | not available on TradeLocker: `REQUIRED_MARGIN_UNSUPPORTED` |
| `Bars(ctx, request)` | price bars: M1 M5 M15 M30 H1 H4 D1 W1 MN1; at most 31 days; `Limit` 1 to 1000; look at `HasMore` |
| `GetCommand(ctx, operation, clientRequestID)` | stored state of a trading command |
| `OrderSend(ctx, request)` | places an order |
| `OrderCancel(ctx, request)` | cancels a pending order |
| `OrderModify(ctx, request)` | changes a pending order |
| `PositionClose(ctx, request)` | closes a quantity of a position; the quantity is needed |
| `PositionModify(ctx, request)` | changes stop loss or take profit |
| `OnQuotes(ctx, symbolIDs)` | stream of prices |
| `OnTrade(ctx)` | stream of positions and orders, repeated even when nothing changed |
| `OnAccount(ctx)` | stream of account figures |

Reads are tried up to three times when the service is briefly unavailable (status `UNAVAILABLE`). `Options.CallTimeout` is the limit for
all tries together. Nothing else is repeated. A `Limit` of 0 in `History` and `Bars` is sent as 1000.
One account object is safe for use by several goroutines.

## Numbers

Money, prices and quantities are decimal text.

```go
price, err := tradelocker.Dec("1.10001")                   // "1e3", "1,5" and "NaN" are refused
balance, err := tradelocker.Text(summary.GetBalance())     // "" means "not available", never zero
```

Quantities are units, not lots. For your own arithmetic use a decimal library or `math/big`, not `float64`.
