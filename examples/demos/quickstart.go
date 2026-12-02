package demos

import (
	"context"
	"fmt"
	"io"

	"github.com/MetaRPC/GoTradeLocker/tradelocker"
)

// QuickStart reads the account and one price. It sends no orders.
func QuickStart(ctx context.Context, account *tradelocker.TradeLockerAccount, out io.Writer) error {
	summary, err := account.AccountSummary(ctx)
	if err != nil {
		return err
	}
	service := tradelocker.NewTradeLockerService(account)
	balance, err := tradelocker.Text(summary.GetBalance())
	if err != nil {
		return err
	}
	equity, err := tradelocker.Text(summary.GetEquity())
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "balance %s %s, equity %s\n", known(balance), summary.GetCurrency(), known(equity))
	quote, err := service.Quote(ctx, "EURUSD")
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "EURUSD %s / %s\n", known(quote.Bid), known(quote.Ask))
	return nil
}

// known shows a value. Empty means "not available", never zero.
func known(text string) string {
	if text == "" {
		return "not available"
	}
	return text
}
