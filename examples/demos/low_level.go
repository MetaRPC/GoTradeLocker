package demos

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	pb "github.com/MetaRPC/GoTradeLocker/package"
	"github.com/MetaRPC/GoTradeLocker/tradelocker"
)

// LowLevel shows raw requests and replies, without the service layer. It sends no orders.
func LowLevel(ctx context.Context, account *tradelocker.TradeLockerAccount, out io.Writer) error {
	capabilities, err := account.GetCapabilities(ctx)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "%s: order types %s\n", capabilities.GetProvider(), strings.Join(capabilities.GetOrderTypes(), ", "))
	symbols, err := account.Symbols(ctx)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "%d instruments\n", len(symbols.GetInstruments()))
	now := time.Now()
	if len(symbols.GetInstruments()) > 0 {
		first := symbols.GetInstruments()[0]
		bars, err := account.Bars(ctx, &pb.BarsRequest{SymbolId: first.GetId(), Period: "H1", FromMs: now.AddDate(0, 0, -1).UnixMilli(), ToMs: now.UnixMilli(), Limit: 10})
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "%d bars of %s\n", len(bars.GetBars()), first.GetName())
	}
	week := &pb.HistoryRequest{FromMs: now.AddDate(0, 0, -7).UnixMilli(), ToMs: now.UnixMilli(), Limit: 100}
	deals, err := account.History(ctx, week)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "%d deals in the last 7 days\n", len(deals.GetDeals()))
	journal, err := account.Journal(ctx)
	if err != nil {
		return err
	}
	for _, entry := range journal.GetEntries() {
		fmt.Fprintln(out, entry.GetTimestampMs(), entry.GetKind(), entry.GetMessage())
	}
	return nil
}
