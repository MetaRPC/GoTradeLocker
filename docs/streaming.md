# Streaming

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

```go
for event, err := range account.OnQuotes(ctx, []string{symbol.GetId()}) {
	if err != nil {
		return err
	}
	fmt.Println(event.GetQuote().GetBid().GetValue(), event.GetQuote().GetAsk().GetValue())
}
```

Leaving the loop closes the stream. So does cancelling the context.

* `OnQuotes(ctx, symbolIDs)`: prices of 1 to 20 symbols
* `OnTrade(ctx)`: positions and orders. Every event is the full list. It is repeated even when nothing changed, so compare it yourself
* `OnAccount(ctx)`: account figures, at least once a second

The stream opens again by itself, on the same connection, when

* the service is briefly unavailable or busy (`UNAVAILABLE`, `RESOURCE_EXHAUSTED`, `RATE_LIMITED`, `AUTHORITY_BUSY`, the resynchronise codes),
* the link breaks (`INTERNAL`, `UNKNOWN` or `CANCELLED` without a reason),
* the service ends it, which it does on every update (`STREAM_ENDED`),
* nothing arrives for 45 seconds (`STREAM_SILENT`). Dead links are also found by a ping.

It waits 0.5 seconds at first and 10 seconds at most. Event sequence numbers then start again. To be told, give a function as the last argument:

```go
account.OnTrade(ctx, func(r tradelocker.Reconnect) { log.Println(r.Stream, "opens again after", r.Reason.Code) })
```

It runs in the goroutine of your loop, before the stream opens again. A panic in it is swallowed.

When your loop body is slow, older events are left out. The next event is then the newest price of each symbol, or the newest list of
`OnTrade` and the newest figures of `OnAccount`, so you never act on old ones. The gaps show in `event.GetSequence()`, and
`event.GetTimestampMs()` is the time of the event.

Any other error is the last value of the loop. Cancelling the context, or its time limit, ends the loop without an error.
After `account.Close()` the last value is `ErrClosed`. After a `Disconnect` of its connection the stream ends with an error.
