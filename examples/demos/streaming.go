package demos

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/MetaRPC/GoTradeLocker/tradelocker"
)

// Streaming prints live EURUSD prices for some time. It sends no orders.
func Streaming(ctx context.Context, account *tradelocker.TradeLockerAccount, out io.Writer, limit time.Duration) error {
	symbol, err := tradelocker.NewTradeLockerService(account).Symbol(ctx, "EURUSD")
	if err != nil {
		return err
	}
	limited, cancel := context.WithTimeout(ctx, limit) // the loop ends quietly when the time is over
	defer cancel()
	reconnecting := func(r tradelocker.Reconnect) { fmt.Fprintln(out, r.Stream, "opens again after", r.Reason.Code) }
	for event, err := range account.OnQuotes(limited, []string{symbol.GetId()}, reconnecting) {
		if err != nil {
			return err
		}
		if quote := event.GetQuote(); quote != nil {
			fmt.Fprintf(out, "%s / %s\n", known(quote.GetBid().GetValue()), known(quote.GetAsk().GetValue()))
		}
	}
	fmt.Fprintln(out, "stream ended")
	return nil
}
