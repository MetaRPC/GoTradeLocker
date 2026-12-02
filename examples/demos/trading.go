package demos

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/big"
	"sync"
	"time"

	pb "github.com/MetaRPC/GoTradeLocker/package"
	"github.com/MetaRPC/GoTradeLocker/tradelocker"
)

// Trading opens the smallest EURUSD position on a DEMO account, protects it and closes it.
//
// From the moment a position may exist until it is known to be closed, every way out of this function prints a WARNING. When ctx ends
// (Ctrl+C) it does not buy any more, or, if it has bought already, it tries once to close. When ctx ends with ErrHardStop it prints the
// warning first, then closes, and disconnects when the close was answered or 2 seconds after it was sent, all within about 4 seconds.
func Trading(ctx context.Context, account *tradelocker.TradeLockerAccount, out io.Writer) (err error) {
	service := tradelocker.NewTradeLockerService(account)
	sugar := tradelocker.NewTradeLockerSugar(service)
	symbol, err := service.Symbol(ctx, "EURUSD")
	if err != nil {
		return err
	}
	units, err := tradelocker.Text(symbol.GetMinQuantity())
	if err != nil {
		return err
	}
	if units == "" {
		units = "1000"
	}
	// On an account that nets positions this order would change your older position.
	older, err := service.PositionsOf(ctx, "EURUSD")
	if err != nil {
		return err
	}
	if len(older) > 0 {
		return errors.New("there is already a EURUSD position on this account; this example does not touch it")
	}
	if err := ctx.Err(); err != nil {
		return err // stopped before the buy
	}

	out = &oneAtATime{out: out}
	open := &mayBeOpen{out: out, may: true}
	defer open.warn()

	// 1. Open. COMPLETED means processed, not filled in full, so look at the position.
	bought, err := sugar.BuyMarketAndWait(ctx, "EURUSD", units)
	// Cleaning up must work also after Ctrl+C, but not for ever.
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancel()
	// On a hard stop the warning comes first, whatever is going on, and the rest gets little time.
	defer context.AfterFunc(ctx, func() {
		if !hardStop(ctx) {
			return
		}
		open.warn()
		time.AfterFunc(hurry, cancel)
		if sent := open.closeSent(); !sent.IsZero() { // the close is on its way already: it gets the rest of its 2 seconds
			Warn(out, "WARNING: the connection may still be open and billed. Check https://mrpc.pro/my")
			time.AfterFunc(max(0, closeFirst-time.Since(sent)), func() { _, _ = account.DisconnectAll(cleanup) })
		}
	})()
	if hardStop(ctx) {
		return endAtOnce(cleanup, account, sugar, bought, err, units, open, out)
	}
	var lost *tradelocker.TradeOutcomeUnknownError
	switch {
	case errors.As(err, &lost):
		bought = lookUp(cleanup, service, lost, bought, units, out)
	case err != nil:
		open.closed() // refused: nothing was executed
		return err
	}
	if bought == nil || bought.Command == nil {
		return err
	}
	fmt.Fprintf(out, "buy: %s %s\n", bought.Command.GetState(), bought.Command.GetErrorCode())
	switch bought.Command.GetState() {
	case pb.CommandState_REJECTED, pb.CommandState_EXPIRED_BEFORE_DISPATCH:
		open.closed()
		return ctx.Err()
	}
	position := bought.Position
	if position == nil {
		// Positions that are new or changed may belong to another trade. They are shown, and left alone.
		fmt.Fprintf(out, "no position is known to belong to this order; %d new or changed, %d older ones gone or smaller\n", len(bought.Candidates), len(bought.OlderChanged))
		return errors.Join(err, ctx.Err())
	}
	open.is(position.GetId())
	fmt.Fprintf(out, "position %s has %s of %s units\n", position.GetId(), position.GetQuantity().GetValue(), units)
	if bought.Existed || bought.Filled == "" {
		fmt.Fprintln(out, "this position is not only from this order; it is left as it is")
		return errors.Join(err, ctx.Err())
	}

	// 2. Protect. A failure here is shown, and the position is closed all the same.
	if ctx.Err() == nil {
		if problem := protect(ctx, sugar, symbol, position, out); problem != nil {
			fmt.Fprintln(out, "no stop loss:", problem)
		}
	}

	if hardStop(ctx) {
		return endAtOnce(cleanup, account, sugar, bought, ctx.Err(), units, open, out)
	}

	// 3. Close the units this order bought, once. A close whose outcome is not known is never sent again.
	open.closing()
	closed, problem := sugar.ClosePart(cleanup, position.GetId(), bought.Filled)
	if problem == nil {
		closed, problem = service.WaitForResult(cleanup, closed)
	} else if errors.As(problem, &lost) {
		closed, problem = service.ResolveOutcome(cleanup, lost)
	}
	if problem != nil {
		fmt.Fprintln(out, "close:", problem)
	} else {
		fmt.Fprintf(out, "close: %s %s\n", closed.GetState(), closed.GetErrorCode())
	}

	// 4. Only the list of positions proves that it is closed.
	left, look := service.FindPosition(cleanup, &pb.Command{PositionId: position.GetId()})
	if look == nil && left == nil {
		open.closed()
	}
	return errors.Join(err, ctx.Err(), problem, look)
}

// mayBeOpen prints the warning, whatever happened.
type mayBeOpen struct {
	out    io.Writer
	mu     sync.Mutex
	may    bool
	id     string
	warned string // what was already printed
	sent   time.Time
}

// closing notes that the close is sent now.
func (m *mayBeOpen) closing() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sent = time.Now()
}

func (m *mayBeOpen) closeSent() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sent
}

func (m *mayBeOpen) is(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.id = id
}

func (m *mayBeOpen) closed() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.may = false
}

// oneAtATime is an output that several steps can use.
type oneAtATime struct {
	mu  sync.Mutex
	out io.Writer
}

func (o *oneAtATime) Write(text []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.out.Write(text)
}

// hurry is the time for everything after a hard stop. Windows ends a program about 5 seconds after its window was closed.
const hurry = 4 * time.Second

// closeFirst is the time a close has for itself before the connection is closed. A Disconnect must not overtake it: a close can wait behind
// another trade, and the service refuses it when its connection is gone.
const closeFirst = 2 * time.Second

// endAtOnce prints the warning first, then closes what this order bought, then disconnects.
func endAtOnce(ctx context.Context, account *tradelocker.TradeLockerAccount, sugar *tradelocker.TradeLockerSugar, bought *tradelocker.MarketResult, problem error, units string, open *mayBeOpen, out io.Writer) error {
	var lost *tradelocker.TradeOutcomeUnknownError
	if problem != nil && !errors.As(problem, &lost) && bought == nil {
		open.closed() // refused: nothing was executed
		return problem
	}
	if bought != nil && bought.Position != nil {
		open.is(bought.Position.GetId())
	}
	open.warn()
	Warn(out, "WARNING: the connection may still be open and billed. Check https://mrpc.pro/my")
	ctx, cancel := context.WithTimeout(ctx, hurry)
	defer cancel()
	if lost != nil && (bought == nil || bought.Position == nil) {
		asking, stop := context.WithTimeout(ctx, 1200*time.Millisecond)
		bought = lookUp(asking, sugar.Service(), lost, bought, units, out)
		stop()
	}
	if bought != nil && bought.Position != nil && !bought.Existed && bought.Filled != "" {
		open.is(bought.Position.GetId())
		answered := make(chan struct{})
		go func() {
			defer close(answered)
			command, err := sugar.ClosePart(ctx, bought.Position.GetId(), bought.Filled)
			if err != nil {
				fmt.Fprintln(out, "close:", err)
			} else {
				fmt.Fprintf(out, "close: %s %s\n", command.GetState(), command.GetErrorCode())
			}
		}()
		select {
		case <-answered:
		case <-time.After(closeFirst):
		}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, err := account.DisconnectAll(ctx); err == nil {
			fmt.Fprintln(out, "disconnected")
		}
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
	return errors.Join(problem, ErrHardStop)
}

func (m *mayBeOpen) warn() {
	m.mu.Lock()
	defer m.mu.Unlock()
	text := "WARNING: a position may be open. Check your positions at the broker now."
	if m.id != "" {
		text = "WARNING: position " + m.id + " may still be open. Check it at the broker now."
	}
	if m.may && m.warned != text {
		m.warned = text
		Warn(m.out, text)
	}
}

// lookUp asks what became of a buy whose result is not known. It only reads. It takes a position only by the id the broker gave this
// order, and counts its units only when there are not more than were ordered. Before the buy there was no EURUSD position.
func lookUp(ctx context.Context, service *tradelocker.TradeLockerService, lost *tradelocker.TradeOutcomeUnknownError, bought *tradelocker.MarketResult, units string, out io.Writer) *tradelocker.MarketResult {
	found, err := service.ResolveOutcome(ctx, lost)
	if err != nil {
		fmt.Fprintln(out, "outcome of the buy:", err)
		return bought
	}
	fmt.Fprintf(out, "outcome of the buy: %s\n", found.GetState())
	result := &tradelocker.MarketResult{Command: found}
	position, err := service.FindPosition(ctx, found)
	if err != nil || position == nil {
		return result
	}
	result.Position = position
	size, good := new(big.Rat).SetString(position.GetQuantity().GetValue())
	ordered, also := new(big.Rat).SetString(units)
	if good && also && position.GetSide() == "buy" && size.Cmp(ordered) <= 0 {
		result.Filled = position.GetQuantity().GetValue()
	}
	return result
}

// protect sets a stop loss ten percent below the price.
func protect(ctx context.Context, sugar *tradelocker.TradeLockerSugar, symbol *pb.Instrument, position *pb.Position, out io.Writer) error {
	quote, err := sugar.Service().Quote(ctx, symbol.GetName())
	if err != nil {
		return err
	}
	price, good := new(big.Rat).SetString(quote.Bid)
	if !good {
		return errors.New("the price is not available")
	}
	stop := price.Mul(price, big.NewRat(9, 10)).FloatString(int(symbol.GetDigits()))
	command, err := sugar.Protect(ctx, position.GetId(), tradelocker.WithStopLoss(stop))
	if err == nil {
		command, err = sugar.Service().WaitForResult(ctx, command)
	}
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "stop loss %s: %s %s\n", stop, command.GetState(), command.GetErrorCode())
	return nil
}
