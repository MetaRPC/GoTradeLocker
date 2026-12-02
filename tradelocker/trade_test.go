package tradelocker_test

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/MetaRPC/GoTradeLocker/package"
	"github.com/MetaRPC/GoTradeLocker/tradelocker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var lostCodes = []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.Unknown, codes.Internal, codes.Canceled}

func TestATradeThatLostItsAnswerIsNeverSentAgain(t *testing.T) {
	for _, code := range lostCodes {
		t.Run(code.String(), func(t *testing.T) {
			e := start(t)
			e.tradeFailure = code
			command, err := e.sugar.BuyMarket(e.ctx, "EURUSD", "1000")
			lost := lostTrade(t, command, err)
			same(t, 1, e.count("OrderSend"))
			same(t, "OrderSend", lost.Operation)
			same(t, "TRADE_OUTCOME_UNKNOWN", lost.Code)
			same(t, code, lost.StatusCode)
			same(t, code, status.Code(lost.Cause))
			same(t, last[*pb.PlaceOrderRequest](e.fake, "OrderSend").ClientRequestId, lost.ClientRequestID)
			same(t, true, regexp.MustCompile("^[0-9a-f]{32}$").MatchString(lost.ClientRequestID))
			command, err = e.service.ResolveOutcome(e.ctx, lost)
			ok(t, err)
			same(t, pb.CommandState_COMPLETED, command.State)
			same(t, lost.ClientRequestID, command.ClientRequestId)
			same(t, "OrderSend", command.Operation)
			same(t, 1, e.count("OrderSend"))
		})
	}
}

func TestNoneOfTheFiveTradingCallsIsEverSentAgain(t *testing.T) {
	for _, name := range tradeNames {
		for _, code := range lostCodes {
			t.Run(name+"/"+code.String(), func(t *testing.T) {
				e := start(t)
				e.tradeFailure = code
				command, err := trades(e.account)[name](e.ctx)
				same(t, name, lostTrade(t, command, err).Operation)
				same(t, 1, e.count(name))
				same(t, 1, e.total())
			})
		}
	}
}

func TestATradeThatTimedOutIsNeverSentAgain(t *testing.T) {
	listener := listen(t)
	e := startOn(t, listener, tradelocker.Options{CallTimeout: 300 * time.Millisecond}, "dns:///"+listener.Addr().String())
	e.tradeDelay = 5 * time.Second
	command, err := trades(e.account)["OrderSend"](e.ctx)
	same(t, codes.DeadlineExceeded, lostTrade(t, command, err).StatusCode)
	same(t, 1, e.count("OrderSend"))
}

func TestACancelledTradeKeepsItsRequestID(t *testing.T) {
	e := start(t)
	e.tradeDelay = 5 * time.Second
	ctx, cancel := context.WithCancel(e.ctx)
	go func() {
		<-e.started
		cancel()
	}()
	command, err := trades(e.account)["OrderSend"](ctx)
	lost := lostTrade(t, command, err)
	same(t, codes.Canceled, lost.StatusCode)
	same(t, last[*pb.PlaceOrderRequest](e.fake, "OrderSend").ClientRequestId, lost.ClientRequestID)
	same(t, 1, e.count("OrderSend"))
	same(t, false, errors.Is(err, context.Canceled), "code that ignores cancelled calls must not ignore a lost trade")

	// Cancelled before it was sent: nothing happened, and that is certain.
	_, err = trades(e.account)["OrderSend"](ctx)
	same(t, "CANCELLED", refused(t, err).Code)
	same(t, true, errors.Is(err, context.Canceled))
	same(t, 1, e.count("OrderSend"))
}

func TestADeadlineOfTheCallerKeepsTheRequestID(t *testing.T) {
	e := start(t)
	e.tradeDelay = 5 * time.Second
	ctx, cancel := context.WithTimeout(e.ctx, 300*time.Millisecond)
	defer cancel()
	command, err := trades(e.account)["OrderModify"](ctx)
	lost := lostTrade(t, command, err)
	same(t, last[*pb.ModifyOrderRequest](e.fake, "OrderModify").ClientRequestId, lost.ClientRequestID)
	same(t, codes.DeadlineExceeded, lost.StatusCode)
	same(t, 1, e.count("OrderModify"))
}

func TestATradeIsNotSentAgainWhenTheServerGoesAway(t *testing.T) {
	e := startOnSocket(t)
	e.tradeDelay = 5 * time.Second
	go func() {
		<-e.started
		e.server.Stop()
	}()
	command, err := trades(e.account)["PositionClose"](e.ctx)
	lostTrade(t, command, err)
	same(t, 1, e.count("PositionClose"))
}

func TestClosingTheAccountDuringATradeIsAnUnknownOutcome(t *testing.T) {
	e := start(t)
	e.tradeDelay = 5 * time.Second
	go func() {
		<-e.started
		_ = e.account.Close()
	}()
	command, err := trades(e.account)["PositionModify"](e.ctx)
	lostTrade(t, command, err)
	same(t, 1, e.count("PositionModify"))
}

func TestAnAnswerWithoutACommandIsAnUnknownOutcome(t *testing.T) {
	for _, name := range tradeNames {
		e := start(t)
		e.tradeEmpty = true
		command, err := trades(e.account)[name](e.ctx)
		lost := lostTrade(t, command, err)
		same(t, name, lost.Operation)
		same(t, codes.Unknown, lost.StatusCode)
		same(t, 1, e.count(name))
	}
}

func TestAnUnknownExecutionIsNotReportedAsFinished(t *testing.T) {
	e := start(t)
	e.tradeFailure, e.commandState = codes.Unavailable, pb.CommandState_EXECUTION_UNKNOWN
	command, err := e.sugar.BuyMarket(e.ctx, "EURUSD", "1")
	lost := lostTrade(t, command, err)
	command, err = e.service.ResolveOutcomeWithin(e.ctx, lost, time.Second)
	ok(t, err)
	same(t, pb.CommandState_EXECUTION_UNKNOWN, command.State)
	same(t, true, e.count("GetCommand") >= 2, "it asks again")
	// The same for a command that was answered.
	command, err = e.service.WaitForResultWithin(e.ctx, command, time.Second)
	ok(t, err)
	same(t, pb.CommandState_EXECUTION_UNKNOWN, command.State)
}

func TestACommandStateThisVersionDoesNotKnowIsNotFinished(t *testing.T) {
	e := start(t)
	e.commandState = 99
	command, err := e.service.ResolveOutcomeWithin(e.ctx, tradelocker.NewTradeOutcomeUnknown("OrderSend", "request-1", ""), 600*time.Millisecond)
	ok(t, err)
	same(t, pb.CommandState(99), command.State)
	same(t, "99", command.State.String())
	same(t, true, e.count("GetCommand") >= 2)
}

func TestWaitingGoesOnUntilTheStateIsFinal(t *testing.T) {
	for _, final := range []pb.CommandState{pb.CommandState_COMPLETED, pb.CommandState_REJECTED, pb.CommandState_EXPIRED_BEFORE_DISPATCH} {
		e := start(t)
		e.states = []pb.CommandState{pb.CommandState_ACCEPTED, pb.CommandState_DISPATCHING, pb.CommandState_SUBMITTED, pb.CommandState_EXECUTION_UNKNOWN, final}
		command, err := e.sugar.BuyMarket(e.ctx, "EURUSD", "1")
		ok(t, err)
		same(t, pb.CommandState_SUBMITTED, command.State)
		command, err = e.service.WaitForResult(e.ctx, command)
		ok(t, err)
		same(t, final, command.State)
		same(t, 5, e.count("GetCommand"))
		asked := e.count("GetCommand")
		_, err = e.service.WaitForResult(e.ctx, command)
		ok(t, err)
		same(t, asked, e.count("GetCommand"), "a final state is not asked again")
		same(t, 1, e.count("OrderSend"))
	}
}

func TestWaitingGoesOnThroughShortFailures(t *testing.T) {
	e := start(t)
	e.pollFailures = []error{status.Error(codes.Unavailable, ""), status.Error(codes.DeadlineExceeded, ""), status.Error(codes.FailedPrecondition, "RATE_LIMITED"),
		status.Error(codes.ResourceExhausted, "AUTHORITY_BUSY: wait"), status.Error(codes.Internal, "stream reset")}
	command, err := e.service.ResolveOutcome(e.ctx, tradelocker.NewTradeOutcomeUnknown("OrderSend", "request-1", ""))
	ok(t, err)
	same(t, pb.CommandState_COMPLETED, command.State)
	same(t, 6, e.count("GetCommand"))
	// A decision of the service ends it, together with the trade it is about.
	e.pollFailures = []error{status.Error(codes.PermissionDenied, "API_KEY_INVALID: no")}
	e.forget()
	_, err = e.service.ResolveOutcome(e.ctx, tradelocker.NewTradeOutcomeUnknown("OrderSend", "request-1", ""))
	lostTrade(t, nil, err)
	same(t, true, strings.Contains(err.Error(), "API_KEY_INVALID"))
	same(t, 1, e.count("GetCommand"))
	e.pollFailures = []error{status.Error(codes.PermissionDenied, "API_KEY_INVALID: no")}
	command, err = e.service.WaitForResult(e.ctx, &pb.Command{Operation: "OrderSend", ClientRequestId: "request-2", State: pb.CommandState_SUBMITTED})
	same(t, "API_KEY_INVALID", refused(t, err).Code)
	same(t, "request-2", refused(t, err).ClientRequestID)
	same(t, pb.CommandState_SUBMITTED, command.State, "the last state comes with the error")
}

func TestWhenTheTimeIsOverNothingIsClaimed(t *testing.T) {
	e := start(t)
	e.commandState = pb.CommandState_SUBMITTED
	command, err := e.sugar.BuyMarket(e.ctx, "EURUSD", "1")
	ok(t, err)
	began := time.Now()
	command, err = e.service.WaitForResultWithin(e.ctx, command, time.Second)
	ok(t, err)
	same(t, pb.CommandState_SUBMITTED, command.State)
	same(t, true, time.Since(began) < 2*time.Second)
	// Nobody could be asked: the lost trade comes back as it was.
	e.failAll = codes.Unavailable
	lost := tradelocker.NewTradeOutcomeUnknown("OrderSend", "request-1", "")
	_, err = e.service.ResolveOutcomeWithin(e.ctx, lost, 600*time.Millisecond)
	same(t, true, err == error(lost))
	// The same when the caller has no more time; the lost trade does not look like a cancelled call.
	ctx, cancel := context.WithTimeout(e.ctx, 300*time.Millisecond)
	defer cancel()
	_, err = e.service.ResolveOutcome(ctx, lost)
	same(t, true, err == error(lost))
	same(t, false, errors.Is(err, context.DeadlineExceeded))
}

func TestARestingOrderIsNotWaitedFor(t *testing.T) {
	e := start(t)
	e.commandState = pb.CommandState_SUBMITTED
	command, err := e.sugar.BuyLimit(e.ctx, "EURUSD", "1", "1.1")
	ok(t, err)
	began := time.Now()
	command, err = e.service.WaitForResult(e.ctx, command)
	ok(t, err)
	same(t, "SUBMITTED o9", command.State.String()+" "+command.OrderId)
	same(t, 1, e.count("GetCommand"))
	// After a restart of the program the order itself says what it is.
	e.commandOrder = &pb.Order{Id: "o9", Type: "stop"}
	command, err = e.service.ResolveOutcome(e.ctx, tradelocker.NewTradeOutcomeUnknown("OrderSend", "request-from-before", ""))
	ok(t, err)
	same(t, pb.CommandState_SUBMITTED, command.State)
	same(t, 2, e.count("GetCommand"))
	same(t, true, time.Since(began) < 2*time.Second)
}

func TestTheOutcomeIsAskedOnTheConnectionOfTheTrade(t *testing.T) {
	e := start(t)
	e.signIn()
	one := e.account.ID()
	e.tradeFailure = codes.Unavailable
	command, err := e.sugar.BuyMarket(e.ctx, "EURUSD", "1")
	lost := lostTrade(t, command, err)
	same(t, one, lost.ConnectionID)
	e.tradeFailure = codes.OK
	answered, err := e.sugar.BuyMarket(e.ctx, "EURUSD", "1")
	ok(t, err)
	_, err = e.account.Connect(e.ctx, "43")
	ok(t, err)
	command, err = e.service.ResolveOutcome(e.ctx, lost)
	ok(t, err)
	same(t, pb.CommandState_COMPLETED, command.State)
	same(t, one, e.header("GetCommand", "id"))
	command, err = e.service.WaitForResult(e.ctx, answered)
	ok(t, err)
	same(t, pb.CommandState_COMPLETED, command.State)
	same(t, one, e.header("GetCommand", "id"))
	// Values a program saved, in another object.
	again := tradelocker.NewTradeLockerService(start(t).account)
	_ = again
	command, err = e.service.ResolveOutcome(e.ctx, tradelocker.NewTradeOutcomeUnknown(lost.Operation, lost.ClientRequestID, lost.ConnectionID))
	ok(t, err)
	same(t, pb.CommandState_COMPLETED, command.State)
}

func TestAnOrderStaysOnItsConnection(t *testing.T) {
	e := start(t)
	e.signIn()
	one := e.account.ID()
	e.slowSymbols = 300 * time.Millisecond
	done := make(chan error)
	go func() {
		_, err := e.sugar.BuyMarket(e.ctx, "EURUSD", "1")
		done <- err
	}()
	seen(t, e.started) // the order is looking up its symbol
	_, err := e.account.Connect(e.ctx, "43")
	ok(t, err)
	ok(t, <-done)
	same(t, one, e.header("OrderSend", "id"))
	same(t, "7", last[*pb.PlaceOrderRequest](e.fake, "OrderSend").SymbolId)
}

func TestResolveOutcomeWaitsForALateRecordAndSaysWhenThereIsNone(t *testing.T) {
	e := start(t)
	lost := tradelocker.NewTradeOutcomeUnknown("OrderSend", "request-1", "")
	e.commandMissing = 2
	command, err := e.service.ResolveOutcome(e.ctx, lost)
	ok(t, err)
	same(t, pb.CommandState_COMPLETED, command.State)
	same(t, 3, e.count("GetCommand"))
	e.commandMissing = 9999
	e.forget()
	began := time.Now()
	_, err = e.service.ResolveOutcome(e.ctx, lost)
	same(t, true, errors.Is(err, tradelocker.ErrNoRecord))
	same(t, true, strings.Contains(err.Error(), "check the open positions"))
	same(t, true, time.Since(began) >= 5*time.Second && time.Since(began) < 10*time.Second, "a late record gets some seconds")
	same(t, 0, e.count("OrderSend"))
	// A connection the service does not know says nothing about the trade.
	e.commandRefused = status.Error(codes.NotFound, "TERMINAL_INSTANCE_NOT_FOUND: connect again")
	e.forget()
	_, err = e.service.ResolveOutcome(e.ctx, lost)
	lostTrade(t, nil, err)
	same(t, true, strings.Contains(err.Error(), "TERMINAL_INSTANCE_NOT_FOUND"))
	same(t, 1, e.count("GetCommand"))
	_, err = e.service.ResolveOutcome(e.ctx, nil)
	notSent(t, err)
	_, err = e.service.WaitForResult(e.ctx, nil)
	notSent(t, err)
}

func position(id, symbol, side, size string) *pb.Position {
	return &pb.Position{Id: id, SymbolId: symbol, Side: side, Quantity: &pb.DecimalValue{Value: size}}
}

func TestBuyMarketAndWaitFindsThePosition(t *testing.T) {
	old := position("old", "7", "buy", "5")
	noID := []pb.CommandState{pb.CommandState_SUBMITTED} // the state without a position id
	for what, c := range map[string]struct {
		states []pb.CommandState
		before *pb.Position
		after  []*pb.Position
		want   string // id, size, filled, existed; candidates; older ones gone or smaller
	}{
		"by its id":                      {nil, old, []*pb.Position{old, position("x", "7", "buy", "1"), position("p9", "7", "buy", "500")}, "p9 500 500 false; ; "},
		"not there":                      {nil, old, []*pb.Position{old}, "; ; "},
		"more than ordered":              {nil, old, []*pb.Position{old, position("p9", "7", "buy", "5000")}, "p9 5000  false; ; "},
		"added to an older one":          {nil, position("p9", "7", "buy", "5000.5"), []*pb.Position{position("p9", "7", "buy", "5900.75")}, "p9 5900.75 900.25 true; ; "},
		"more than ordered was added":    {nil, position("p9", "7", "buy", "5000"), []*pb.Position{position("p9", "7", "buy", "11000")}, "p9 11000  true; ; "},
		"against an older one":           {nil, position("p9", "7", "sell", "5000"), []*pb.Position{position("p9", "7", "sell", "4000")}, "p9 4000  true; ; p9"},
		"an older one turned around":     {nil, position("p9", "7", "sell", "1000"), []*pb.Position{position("p9", "7", "buy", "900")}, "p9 900  true; ; p9"},
		"turned around and larger":       {nil, position("p9", "7", "sell", "300"), []*pb.Position{position("p9", "7", "buy", "700")}, "p9 700  true; ; p9"},
		"an older one that did not grow": {nil, position("p9", "7", "buy", "5"), []*pb.Position{position("p9", "7", "buy", "5")}, "p9 5  true; ; "},
		"an older one is gone":           {nil, old, []*pb.Position{}, "; ; old"},
		"without an id, a new one":       {noID, old, []*pb.Position{old, position("new", "7", "buy", "1000"), position("z", "8", "buy", "1")}, "; new; "},
		"without an id, the same size":   {noID, old, []*pb.Position{old, position("new", "7", "buy", "1000")}, "; new; "},
		"without an id, a bigger one":    {noID, old, []*pb.Position{position("old", "7", "buy", "1005")}, "; old; "},
		"without an id, a smaller one":   {noID, position("old", "7", "sell", "5000"), []*pb.Position{position("old", "7", "sell", "4000")}, "; old; old"},
		"without an id, two candidates":  {noID, old, []*pb.Position{old, position("a", "7", "buy", "1"), position("b", "7", "sell", "1")}, "; a b; "},
		"without an id, nothing new":     {noID, old, []*pb.Position{old}, "; ; "},
		"without an id, the older gone":  {noID, old, []*pb.Position{}, "; ; old"},
	} {
		t.Run(what, func(t *testing.T) {
			t.Parallel()
			e := start(t)
			e.positions, e.afterOrder, e.states = []*pb.Position{c.before}, c.after, c.states
			if c.states != nil { // do not wait 45 seconds for a state that never becomes final
				e.commandOrder = &pb.Order{Type: "limit"}
			}
			result, err := e.sugar.BuyMarketAndWait(e.ctx, "EURUSD", "1000")
			ok(t, err)
			got := ""
			if result.Position != nil {
				got = fmt.Sprint(result.Position.Id, " ", result.Position.Quantity.Value, " ", result.Filled, " ", result.Existed)
			}
			same(t, c.want, got+"; "+ids(result.Candidates)+"; "+ids(result.OlderChanged))
			same(t, 1, e.count("OrderSend"))
		})
	}
}

func ids(positions []*pb.Position) string {
	var all []string
	for _, position := range positions {
		all = append(all, position.Id)
	}
	return strings.Join(all, " ")
}

func TestAPositionIsAlsoFoundByTheConfirmedPosition(t *testing.T) {
	e := start(t)
	found, err := e.service.FindPosition(e.ctx, &pb.Command{ConfirmedPosition: &pb.Position{Id: "p2"}})
	ok(t, err)
	same(t, "p2", found.Id)
}

func TestARejectedOrderNeverGetsAPosition(t *testing.T) {
	for _, state := range []pb.CommandState{pb.CommandState_REJECTED, pb.CommandState_EXPIRED_BEFORE_DISPATCH} {
		e := start(t)
		e.positions, e.afterOrder, e.states = []*pb.Position{}, []*pb.Position{position("p9", "7", "buy", "1000")}, []pb.CommandState{state}
		result, err := e.sugar.BuyMarketAndWait(e.ctx, "EURUSD", "1000")
		ok(t, err)
		same(t, true, result.Position == nil && len(result.Candidates) == 0 && result.Filled == "")
	}
}

func TestBuyMarketAndWaitWithAProblem(t *testing.T) {
	e := start(t)
	e.states = []pb.CommandState{pb.CommandState_REJECTED}
	result, err := e.sugar.SellMarketAndWait(e.ctx, "EURUSD", "1000")
	ok(t, err)
	same(t, true, result.Command.State == pb.CommandState_REJECTED && result.Position == nil)
	same(t, "sell", last[*pb.PlaceOrderRequest](e.fake, "OrderSend").Side)
	e.tradeFailure = codes.Unavailable
	result, err = e.sugar.BuyMarketAndWait(e.ctx, "EURUSD", "1000")
	same(t, true, result == nil)
	lostTrade(t, nil, err)
	same(t, 2, e.count("OrderSend"))
	e.tradeFailure, e.pollFailures = codes.OK, []error{status.Error(codes.PermissionDenied, "API_KEY_INVALID: no")}
	result, err = e.sugar.BuyMarketAndWait(e.ctx, "EURUSD", "1000")
	lost := lostTrade(t, nil, err)
	same(t, true, strings.Contains(fmt.Sprint(lost.Cause), "API_KEY_INVALID"))
	same(t, last[*pb.PlaceOrderRequest](e.fake, "OrderSend").ClientRequestId, lost.ClientRequestID)
	same(t, pb.CommandState_SUBMITTED, result.Command.State, "the order was sent, so its state comes with the error")
	_, err = e.sugar.BuyMarketAndWait(e.ctx, "NOPE", "1")
	same(t, "SYMBOL_NOT_FOUND", refused(t, err).Code)
	same(t, 3, e.count("OrderSend"))
}

func TestStoppingOrClosingDuringBuyMarketAndWaitKeepsTheRequestID(t *testing.T) {
	for what, stop := range map[string]func(*env, func()){
		"stopped by the caller": func(_ *env, cancel func()) { cancel() },
		"the object is closed":  func(e *env, _ func()) { _ = e.account.Close() },
		"disconnected":          func(e *env, _ func()) { _ = e.account.Disconnect(context.Background()) },
	} {
		t.Run(what, func(t *testing.T) {
			e := start(t)
			e.signIn()
			e.states = []pb.CommandState{pb.CommandState_SUBMITTED}
			if what == "disconnected" { // then the search for the position fails
				e.states = []pb.CommandState{pb.CommandState_SUBMITTED, pb.CommandState_COMPLETED}
			}
			ctx, cancel := context.WithCancel(e.ctx)
			defer cancel()
			go func() {
				for e.count("GetCommand") == 0 {
					time.Sleep(time.Millisecond)
				}
				stop(e, cancel)
			}()
			result, err := e.sugar.BuyMarketAndWait(ctx, "EURUSD", "1000")
			lost := lostTrade(t, nil, err)
			same(t, last[*pb.PlaceOrderRequest](e.fake, "OrderSend").ClientRequestId, lost.ClientRequestID)
			same(t, true, lost.ConnectionID != "" && result.Command != nil)
			same(t, false, errors.Is(err, context.Canceled))
			same(t, 1, e.count("OrderSend"))
		})
	}
}

func TestAStopIsNeverSwallowed(t *testing.T) {
	e := start(t) // the stop comes while the last close is being answered
	ctx, cancel := context.WithCancel(e.ctx)
	e.lastClose = func(n int) (*pb.Command, error) {
		if n == 3 {
			time.AfterFunc(30*time.Millisecond, cancel)
			time.Sleep(60 * time.Millisecond)
		}
		return nil, nil
	}
	done, err := e.sugar.CloseAll(ctx)
	same(t, 3, len(done))
	same(t, true, err != nil)
	same(t, 0, e.count("OrderSend"))
	// The stop comes after the very last answer, or just before a question.
	for what, run := range map[string]func(*env, context.Context) (bool, error){
		"after/PositionClose": func(e *env, ctx context.Context) (bool, error) {
			e.tradeState = pb.CommandState_COMPLETED // all clear; unclear answers have tests of their own
			done, err := e.sugar.CloseAll(ctx)
			return len(done) == 3 && done[2].Command != nil, err
		},
		"before/GetCommand": func(e *env, ctx context.Context) (bool, error) {
			command, err := e.service.WaitForResult(ctx, &pb.Command{Operation: "OrderSend", ClientRequestId: "request-1", State: pb.CommandState_SUBMITTED})
			return command.GetState() == pb.CommandState_SUBMITTED, err
		},
		"after/GetCommand": func(e *env, ctx context.Context) (bool, error) {
			command, err := e.service.WaitForResult(ctx, &pb.Command{Operation: "OrderSend", ClientRequestId: "request-1", State: pb.CommandState_SUBMITTED})
			return command.GetState() == pb.CommandState_COMPLETED, err
		},
	} {
		t.Run(what, func(t *testing.T) {
			moment, method, _ := strings.Cut(what, "/")
			number, stop := 0, func() {}
			e := startOnSocket(t, grpc.WithUnaryInterceptor(func(ctx context.Context, full string, request, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, options ...grpc.CallOption) error {
				mine := strings.HasSuffix(full, "/"+method)
				if mine {
					number++
				}
				if mine && moment == "before" {
					stop()
				}
				err := invoke(ctx, full, request, reply, conn, options...)
				if mine && moment == "after" && (method != "PositionClose" || number == 3) {
					stop()
				}
				return err
			}))
			ctx, cancel := context.WithCancel(e.ctx)
			defer cancel()
			stop = cancel
			kept, err := run(e, ctx)
			same(t, "CANCELLED", refused(t, err).Code)
			same(t, true, kept, "what is known comes with the stop")
		})
	}
	_, err = e.sugar.BuyMarket(ctx, "EURUSD", "1")
	same(t, "CANCELLED", refused(t, err).Code)
	same(t, 0, e.count("OrderSend"), "a loop of closing and buying sends nothing after a stop")

	e = start(t) // the stop comes while the last answer of a wait is read
	ctx, cancel = context.WithCancel(e.ctx)
	e.states = []pb.CommandState{pb.CommandState_SUBMITTED}
	time.AfterFunc(400*time.Millisecond, cancel)
	command, err := e.service.WaitForResult(ctx, &pb.Command{Operation: "OrderSend", ClientRequestId: "request-1", State: pb.CommandState_SUBMITTED})
	same(t, "CANCELLED", refused(t, err).Code)
	same(t, pb.CommandState_SUBMITTED, command.State)
}

func TestOneRequestIDOnTwoConnectionsIsNeverGuessed(t *testing.T) {
	e := start(t)
	e.signIn()
	one := e.account.ID()
	request := func() *pb.PlaceOrderRequest {
		return &pb.PlaceOrderRequest{ClientRequestId: "signal-1", SymbolId: "7", Side: "buy", Type: "market", Quantity: &pb.DecimalValue{Value: "1"}}
	}
	first, err := e.account.OrderSend(e.ctx, request())
	ok(t, err)
	_, err = e.account.Connect(e.ctx, "43")
	ok(t, err)
	two := e.account.ID()
	second, err := e.account.OrderSend(e.ctx, request())
	ok(t, err)
	e.mu.Lock()
	delete(e.commands, "signal-1") // known on both
	e.mu.Unlock()
	for command, connection := range map[*pb.Command]string{first: one, second: two} {
		_, err = e.service.WaitForResult(e.ctx, command)
		ok(t, err)
		same(t, connection, e.header("GetCommand", "id"), "a returned command knows its connection")
	}
	e.forget()
	copied := proto.Clone(first).(*pb.Command)
	_, err = e.service.WaitForResult(e.ctx, copied)
	same(t, "AMBIGUOUS_REQUEST_ID", refused(t, err).Code)
	_, err = e.service.ResolveOutcome(e.ctx, tradelocker.NewTradeOutcomeUnknown("OrderSend", "signal-1", ""))
	same(t, "AMBIGUOUS_REQUEST_ID", refused(t, err).Code)
	same(t, 0, e.total())
	_, err = e.service.WaitForResult(e.account.OnConnection(e.ctx, one), copied)
	ok(t, err)
	same(t, one, e.header("GetCommand", "id"))
	_, err = e.service.ResolveOutcome(e.ctx, tradelocker.NewTradeOutcomeUnknown("OrderSend", "signal-1", two))
	ok(t, err)
	same(t, two, e.header("GetCommand", "id"))
}

func TestFindPosition(t *testing.T) {
	e := start(t)
	found, err := e.service.FindPosition(e.ctx, &pb.Command{PositionId: "p2"})
	ok(t, err)
	same(t, "p2", found.Id)
	for _, command := range []*pb.Command{nil, {}, {PositionId: "nope"}} {
		found, err = e.service.FindPosition(e.ctx, command)
		ok(t, err)
		same(t, true, found == nil)
	}
}

func TestEveryErrorOfATradingCallHasTheRequestID(t *testing.T) {
	e := start(t)
	e.signIn()
	e.tradeFailure, e.tradeDetail = codes.PermissionDenied, "API_KEY_READ_ONLY: no trading"
	for name, send := range trades(e.account) {
		_, err := send(e.ctx)
		same(t, true, len(refused(t, err).ClientRequestID) == 32, name)
		same(t, e.account.ID(), refused(t, err).ConnectionID)
	}
	id := tradelocker.WithRequestID("request-46")
	_, refusedOrder := e.sugar.BuyMarket(e.ctx, "EURUSD", "1", id)
	_, unknownSymbol := e.sugar.BuyMarket(e.ctx, "NOPE", "1", id)
	_, badQuantity := e.sugar.BuyMarket(e.ctx, "EURUSD", "0", id)
	_, badPrice := e.sugar.BuyLimit(e.ctx, "EURUSD", "1", "x", id)
	_, unknownPosition := e.sugar.Close(e.ctx, "nope", id)
	_, badPart := e.sugar.ClosePart(e.ctx, "p1", "0", id)
	_, badStop := e.sugar.Protect(e.ctx, "p1", tradelocker.WithStopLoss("0"), id)
	for number, err := range []error{refusedOrder, unknownSymbol, badQuantity, badPrice, unknownPosition, badPart, badStop} {
		if got := refused(t, err).ClientRequestID; got != "request-46" {
			t.Errorf("error %d has the request id %q: %v", number, got, err)
		}
	}
	_, err := e.sugar.BuyMarket(e.ctx, "NOPE", "1")
	same(t, true, refused(t, err).ClientRequestID != "")
}

func TestARejectedCommandIsNotAnError(t *testing.T) {
	e := start(t)
	e.tradeState = pb.CommandState_REJECTED
	command, err := e.sugar.BuyMarket(e.ctx, "EURUSD", "1")
	ok(t, err)
	same(t, pb.CommandState_REJECTED, command.State)
	same(t, 1, e.count("OrderSend"))
}

func TestARefusedTradeIsAnOrdinaryError(t *testing.T) {
	e := start(t)
	e.tradeFailure, e.tradeDetail = codes.PermissionDenied, "API_KEY_READ_ONLY: no trading"
	_, err := e.sugar.SellMarket(e.ctx, "EURUSD", "1")
	same(t, "API_KEY_READ_ONLY", refused(t, err).Code)
	same(t, 1, e.count("OrderSend"))
}

func TestOrdersCarryExactDecimalsAndTheCallersRequestID(t *testing.T) {
	e := start(t)
	_, err := e.service.Order(e.ctx, tradelocker.OrderParams{Symbol: "eurusd", Side: "buy", Type: "limit", Quantity: "1000.5", Price: "1.00001", StopLoss: "0.00001", ClientRequestID: "my-request-1"})
	ok(t, err)
	o := last[*pb.PlaceOrderRequest](e.fake, "OrderSend")
	same(t, "7 buy limit 1000.5 1.00001 0.00001 my-request-1", o.SymbolId+" "+o.Side+" "+o.Type+" "+o.Quantity.Value+" "+o.Price.Value+" "+o.StopLoss.Value+" "+o.ClientRequestId)
	same(t, true, o.TakeProfit == nil)
}

func TestBadOrdersAreRefusedBeforeAnythingIsSent(t *testing.T) {
	e := start(t)
	good := tradelocker.OrderParams{Symbol: "EURUSD", Side: "buy", Type: "market", Quantity: "1"}
	for _, spoil := range []func(*tradelocker.OrderParams){
		func(o *tradelocker.OrderParams) { o.Side = "long" },
		func(o *tradelocker.OrderParams) { o.Type = "iceberg" },
		func(o *tradelocker.OrderParams) { o.Type = "limit" },
		func(o *tradelocker.OrderParams) { o.Type = "stop" },
		func(o *tradelocker.OrderParams) { o.Quantity = "0" },
		func(o *tradelocker.OrderParams) { o.Quantity = "0.00" },
		func(o *tradelocker.OrderParams) { o.Quantity = "-1" },
		func(o *tradelocker.OrderParams) { o.Quantity = "" },
		func(o *tradelocker.OrderParams) { o.Quantity = "1e3" },
		func(o *tradelocker.OrderParams) { o.Quantity = "NaN" },
		func(o *tradelocker.OrderParams) { o.Type, o.Price = "limit", "1,1" },
		func(o *tradelocker.OrderParams) { o.StopLoss = "x" },
		func(o *tradelocker.OrderParams) { o.TakeProfit = "+1" },
		func(o *tradelocker.OrderParams) { o.Symbol = "" },
		func(o *tradelocker.OrderParams) { o.Price = "1.1" },
		func(o *tradelocker.OrderParams) { o.Type, o.Price = "limit", "-1" },
		func(o *tradelocker.OrderParams) { o.Type, o.Price = "stop", "0" },
		func(o *tradelocker.OrderParams) { o.StopLoss = "0.00" },
		func(o *tradelocker.OrderParams) { o.TakeProfit = "-0.1" },
		func(o *tradelocker.OrderParams) { o.ClientRequestID = "short" },
		func(o *tradelocker.OrderParams) { o.ClientRequestID = "has spaces in it" },
	} {
		order := good
		spoil(&order)
		_, err := e.service.Order(e.ctx, order)
		notSent(t, err)
	}
	unknown := good
	unknown.Symbol = "NOPE"
	_, err := e.service.Order(e.ctx, unknown)
	same(t, "SYMBOL_NOT_FOUND", refused(t, err).Code)
	raw := func(spoil func(*pb.PlaceOrderRequest)) (*pb.Command, error) {
		request := &pb.PlaceOrderRequest{SymbolId: "7", Side: "buy", Type: "market", Quantity: &pb.DecimalValue{Value: "1"}}
		spoil(request)
		return e.account.OrderSend(e.ctx, request)
	}
	for number, call := range []func() (*pb.Command, error){
		func() (*pb.Command, error) {
			return e.sugar.BuyMarket(e.ctx, "EURUSD", "1", tradelocker.WithStopLoss("1.0"))
		},
		func() (*pb.Command, error) {
			return e.sugar.SellMarket(e.ctx, "EURUSD", "1", tradelocker.WithTakeProfit("1.0"))
		},
		func() (*pb.Command, error) { return e.sugar.BuyLimit(e.ctx, "EURUSD", "1", "") },
		func() (*pb.Command, error) {
			return e.sugar.BuyLimit(e.ctx, "EURUSD", "1", "1.1", tradelocker.WithStopLoss(""))
		},
		func() (*pb.Command, error) {
			return e.sugar.BuyMarket(e.ctx, "EURUSD", "1", tradelocker.WithRequestID(""))
		},
		func() (*pb.Command, error) { return e.sugar.Close(e.ctx, "") },
		func() (*pb.Command, error) { return e.sugar.Close(e.ctx, "p1", tradelocker.WithStopLoss("1")) },
		func() (*pb.Command, error) { return e.sugar.ClosePart(e.ctx, "p1", "") },
		func() (*pb.Command, error) { return e.sugar.ClosePart(e.ctx, "p1", "0") },
		func() (*pb.Command, error) { return e.sugar.Protect(e.ctx, "p1") },
		func() (*pb.Command, error) { return e.sugar.Protect(e.ctx, "", tradelocker.WithStopLoss("1")) },
		func() (*pb.Command, error) { return e.sugar.Protect(e.ctx, "p1", tradelocker.WithStopLoss("1e3")) },
		func() (*pb.Command, error) { return e.sugar.ClosePart(e.ctx, "p1", "-1") },
		func() (*pb.Command, error) { return e.sugar.ClosePart(e.ctx, "", "1") },
		func() (*pb.Command, error) { return e.sugar.Close(e.ctx, "p1", tradelocker.WithRequestID("short")) },
		func() (*pb.Command, error) { return e.sugar.Protect(e.ctx, "p1", tradelocker.WithTakeProfit("0")) },
		func() (*pb.Command, error) { return e.sugar.Protect(e.ctx, "p1", tradelocker.WithStopLoss("-1")) },
		func() (*pb.Command, error) { return e.sugar.ClearProtection(e.ctx, "p1", false, false) },
		func() (*pb.Command, error) { return e.sugar.ClearProtection(e.ctx, "", true, true) },
		func() (*pb.Command, error) {
			return e.sugar.ClearProtection(e.ctx, "p1", true, true, tradelocker.WithStopLoss("1"))
		},
		func() (*pb.Command, error) { return e.account.OrderSend(e.ctx, nil) },
		func() (*pb.Command, error) { return raw(func(r *pb.PlaceOrderRequest) { r.Quantity.Value = "1.5f" }) },
		func() (*pb.Command, error) { return raw(func(r *pb.PlaceOrderRequest) { r.Quantity.Value = "0" }) },
		func() (*pb.Command, error) { return raw(func(r *pb.PlaceOrderRequest) { r.Quantity = nil }) },
		func() (*pb.Command, error) {
			return raw(func(r *pb.PlaceOrderRequest) { r.Price = &pb.DecimalValue{Value: "1"} })
		},
		func() (*pb.Command, error) {
			return raw(func(r *pb.PlaceOrderRequest) { r.StopLoss = &pb.DecimalValue{} })
		},
		func() (*pb.Command, error) { return raw(func(r *pb.PlaceOrderRequest) { r.Type = "limit" }) },
		func() (*pb.Command, error) { return raw(func(r *pb.PlaceOrderRequest) { r.Type = "" }) },
		func() (*pb.Command, error) { return raw(func(r *pb.PlaceOrderRequest) { r.Side = "long" }) },
		func() (*pb.Command, error) { return raw(func(r *pb.PlaceOrderRequest) { r.SymbolId = "" }) },
		func() (*pb.Command, error) { return e.account.OrderCancel(e.ctx, &pb.CancelOrderRequest{}) },
		func() (*pb.Command, error) {
			return e.account.OrderModify(e.ctx, &pb.ModifyOrderRequest{OrderId: "o1"})
		},
		func() (*pb.Command, error) {
			return e.account.OrderModify(e.ctx, &pb.ModifyOrderRequest{Price: &pb.DecimalValue{Value: "1"}})
		},
		func() (*pb.Command, error) {
			return e.account.PositionClose(e.ctx, &pb.ClosePositionRequest{PositionId: "p1"})
		},
		func() (*pb.Command, error) {
			return e.account.PositionClose(e.ctx, &pb.ClosePositionRequest{Quantity: &pb.DecimalValue{Value: "1"}})
		},
		func() (*pb.Command, error) {
			return e.account.PositionModify(e.ctx, &pb.ModifyPositionRequest{PositionId: "p1"})
		},
		func() (*pb.Command, error) {
			return e.account.OrderModify(e.ctx, &pb.ModifyOrderRequest{OrderId: "o1", StopLoss: &pb.ProtectionChange{}})
		},
		func() (*pb.Command, error) {
			return e.account.OrderCancel(e.ctx, &pb.CancelOrderRequest{OrderId: "o1", ClientRequestId: "bad id!!!"})
		},
		func() (*pb.Command, error) {
			return e.account.OrderCancel(e.ctx, &pb.CancelOrderRequest{OrderId: "\xff\xfe"})
		},
	} {
		if _, err := call(); !errors.Is(err, tradelocker.ErrInvalidArgument) {
			t.Errorf("bad call %d was not refused: %v", number, err)
		}
	}
	for _, name := range tradeNames {
		same(t, 0, e.count(name), name)
	}
}

func TestTheCallersRequestIsNotChanged(t *testing.T) {
	e := start(t)
	request := &pb.CancelOrderRequest{OrderId: "o1"}
	ids := map[string]bool{}
	for range 2 {
		_, err := e.account.OrderCancel(e.ctx, request)
		ok(t, err)
		same(t, "", request.ClientRequestId)
		ids[last[*pb.CancelOrderRequest](e.fake, "OrderCancel").ClientRequestId] = true
	}
	same(t, 2, len(ids), "every trade has its own request id")
	same(t, 2, e.count("OrderCancel"))
}

func TestSugarSendsWhatItsNameSays(t *testing.T) {
	e := start(t)
	type call func(context.Context, string, string, ...tradelocker.TradeOption) (*pb.Command, error)
	at := func(pending func(context.Context, string, string, string, ...tradelocker.TradeOption) (*pb.Command, error)) call {
		return func(ctx context.Context, symbol, units string, options ...tradelocker.TradeOption) (*pb.Command, error) {
			return pending(ctx, symbol, units, "1.1", append(options, tradelocker.WithStopLoss("1.0"), tradelocker.WithTakeProfit("1.2"))...)
		}
	}
	for want, send := range map[string]call{
		"buy market": e.sugar.BuyMarket, "sell market": e.sugar.SellMarket, "buy limit": at(e.sugar.BuyLimit),
		"sell limit": at(e.sugar.SellLimit), "buy stop": at(e.sugar.BuyStop), "sell stop": at(e.sugar.SellStop),
	} {
		_, err := send(e.ctx, "EURUSD", "10", tradelocker.WithRequestID("request-42"))
		ok(t, err)
		o := last[*pb.PlaceOrderRequest](e.fake, "OrderSend")
		same(t, want, o.Side+" "+o.Type)
		same(t, "request-42", o.ClientRequestId)
		same(t, "10", o.Quantity.Value)
		pending := o.Type != "market"
		same(t, pending, o.Price.GetValue() == "1.1", want)
		same(t, pending, o.StopLoss.GetValue() == "1.0", want)
		same(t, pending, o.TakeProfit.GetValue() == "1.2", want)
		same(t, pending, o.Price != nil, want)
	}
}

func TestProtectAndCloseSendOnlyWhatWasGiven(t *testing.T) {
	e := start(t)
	_, err := e.sugar.Protect(e.ctx, "p1", tradelocker.WithTakeProfit("1.2"))
	ok(t, err)
	changed := last[*pb.ModifyPositionRequest](e.fake, "PositionModify")
	same(t, "p1 1.2", changed.PositionId+" "+changed.TakeProfit.GetValue().GetValue())
	same(t, true, changed.StopLoss == nil)
	_, err = e.sugar.ClosePart(e.ctx, "p1", "500", tradelocker.WithRequestID("request-43"))
	ok(t, err)
	closed := last[*pb.ClosePositionRequest](e.fake, "PositionClose")
	same(t, "500 request-43", closed.Quantity.Value+" "+closed.ClientRequestId)
}

func TestClearProtectionSendsClear(t *testing.T) {
	e := start(t)
	for _, c := range []struct{ stopLoss, takeProfit bool }{{true, false}, {false, true}, {true, true}} {
		_, err := e.sugar.ClearProtection(e.ctx, "p1", c.stopLoss, c.takeProfit, tradelocker.WithRequestID("request-44"))
		ok(t, err)
		changed := last[*pb.ModifyPositionRequest](e.fake, "PositionModify")
		same(t, "p1 request-44", changed.PositionId+" "+changed.ClientRequestId)
		same(t, c.stopLoss, changed.StopLoss != nil)
		same(t, c.takeProfit, changed.TakeProfit != nil)
		same(t, c.stopLoss, changed.StopLoss.GetClear())
		same(t, c.takeProfit, changed.TakeProfit.GetClear())
	}
}

func TestCloseSendsThePositionsOwnQuantity(t *testing.T) {
	e := start(t)
	for id, quantity := range map[string]string{"p1": "1000.50", "p9": "0.00000001"} {
		_, err := e.sugar.Close(e.ctx, id, tradelocker.WithRequestID("request-45"))
		ok(t, err)
		closed := last[*pb.ClosePositionRequest](e.fake, "PositionClose")
		same(t, id+" "+quantity+" request-45", closed.PositionId+" "+closed.Quantity.GetValue()+" "+closed.ClientRequestId, "the text as it is")
	}
	same(t, 2, e.count("PositionClose"))
	_, err := e.sugar.Close(e.ctx, "nope")
	failure := refused(t, err)
	same(t, "POSITION_NOT_FOUND", failure.Code)
	same(t, codes.NotFound, failure.StatusCode)
	same(t, 2, e.count("PositionClose"), "nothing was sent")
}

func TestCloseAllSendsEachPositionsOwnQuantity(t *testing.T) {
	e := start(t)
	e.rejectCloses = true
	done, err := e.sugar.CloseAllOf(e.ctx, "EURUSD")
	ok(t, err)
	same(t, "1000.50", last[*pb.ClosePositionRequest](e.fake, "PositionClose").Quantity.GetValue())
	same(t, 1, len(done))
	same(t, pb.CommandState_REJECTED, done[0].Command.State, "a refused close is a command, not an error")
	same(t, "NOT_ENOUGH_MONEY", done[0].Command.ErrorCode)
	same(t, true, done[0].Attempted && done[0].Err == nil && done[0].PositionID == "p1")
	same(t, last[*pb.ClosePositionRequest](e.fake, "PositionClose").ClientRequestId, done[0].ClientRequestID)
	done, err = e.sugar.CloseAll(e.ctx)
	ok(t, err)
	same(t, 3, len(done))
	same(t, 4, e.count("PositionClose"), "every position once")
	same(t, "0.00000001", last[*pb.ClosePositionRequest](e.fake, "PositionClose").Quantity.GetValue())
	same(t, 2, e.count("OpenedOrders"))
	_, err = e.sugar.CloseAllOf(e.ctx, "")
	same(t, "SYMBOL_NOT_FOUND", refused(t, err).Code, "no symbol must not mean every symbol")
	same(t, 4, e.count("PositionClose"))
}

func TestCloseAllGoesOnAfterARefusal(t *testing.T) {
	e := start(t)
	e.lastClose = func(n int) (*pb.Command, error) {
		if n == 2 {
			return nil, status.Error(codes.PermissionDenied, "API_KEY_READ_ONLY: no trading")
		}
		return nil, nil
	}
	done, err := e.sugar.CloseAll(e.ctx)
	ok(t, err)
	same(t, 3, e.count("PositionClose"))
	same(t, "API_KEY_READ_ONLY", refused(t, done[1].Err).Code)
	same(t, done[1].ClientRequestID, refused(t, done[1].Err).ClientRequestID)
	same(t, true, done[0].Command != nil && done[2].Command != nil && done[2].Attempted)
}

func TestCloseAllStopsAfterAnUnknownOutcomeAndLosesNothing(t *testing.T) {
	for what, second := range map[string]func() (*pb.Command, error){
		"the answer is lost": func() (*pb.Command, error) { return nil, status.Error(codes.Unavailable, "") },
		"the broker does not know": func() (*pb.Command, error) {
			return &pb.Command{State: pb.CommandState_EXECUTION_UNKNOWN, Operation: "PositionClose"}, nil
		},
	} {
		t.Run(what, func(t *testing.T) {
			e := start(t)
			e.signIn()
			e.lastClose = func(n int) (*pb.Command, error) {
				if n == 2 {
					return second()
				}
				return nil, nil
			}
			done, err := e.sugar.CloseAll(e.ctx)
			lost := lostTrade(t, nil, err)
			same(t, 2, e.count("PositionClose"))
			same(t, 3, len(done))
			same(t, true, done[0].Attempted && done[0].Command.GetPositionId() == "p9" && len(done[0].ClientRequestID) == 32)
			same(t, true, done[1].Attempted && done[1].ClientRequestID == lost.ClientRequestID)
			same(t, "PositionClose", lost.Operation)
			same(t, e.account.ID(), lost.ConnectionID)
			same(t, tradelocker.CloseResult{PositionID: "p9"}, done[2], "not attempted")
		})
	}
}

// moments of a trade at which a caller can stop. Nothing here depends on time.
const (
	beforeIt    = "before it leaves"
	atTheServer = "at the server"
	onItsWay    = "when the answer is on its way"
)

// stopping is a service that stops the caller, or closes the object, at one moment of one call. call counts from 1.
func stopping(t *testing.T, how, method, moment string, call int) (*env, context.Context) {
	var e *env
	var once sync.Once
	ctx, cancel := context.WithCancel(context.Background())
	stop := func() {
		once.Do(func() {
			if how == "close the object" {
				_ = e.account.Close()
			} else {
				cancel()
			}
		})
	}
	returned := make(chan struct{})
	number := 0
	e = startOnSocket(t, grpc.WithUnaryInterceptor(func(ctx context.Context, full string, request, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, options ...grpc.CallOption) error {
		mine := strings.HasSuffix(full, "/"+method)
		if mine {
			number++
		}
		mine = mine && number == call
		if mine && moment == beforeIt {
			stop()
		}
		err := invoke(ctx, full, request, reply, conn, options...)
		if mine && moment == onItsWay {
			stop()
		}
		if mine && moment == atTheServer {
			close(returned)
		}
		return err
	}))
	if moment == atTheServer {
		e.atServer = func(reached string) {
			if reached == method && e.count(method) == call {
				stop()
				<-returned // the answer never comes before the caller has stopped
			}
		}
	}
	t.Cleanup(cancel)
	return e, ctx
}

// plainStop is the error of a stop after which nothing is unknown.
func plainStop(t *testing.T, how string, err error) {
	t.Helper()
	want := "CANCELLED"
	if how == "close the object" {
		want = "CLIENT_CLOSED"
	}
	same(t, want, refused(t, err).Code)
}

var answers = map[string]struct {
	state pb.CommandState
	err   error
	final bool
}{
	"ACCEPTED":                {state: pb.CommandState_ACCEPTED},
	"DISPATCHING":             {state: pb.CommandState_DISPATCHING},
	"SUBMITTED":               {state: pb.CommandState_SUBMITTED},
	"EXECUTION_UNKNOWN":       {state: pb.CommandState_EXECUTION_UNKNOWN},
	"a state nobody knows":    {state: 99},
	"a lost answer":           {err: status.Error(codes.Unavailable, "")},
	"COMPLETED":               {state: pb.CommandState_COMPLETED, final: true},
	"REJECTED":                {state: pb.CommandState_REJECTED, final: true},
	"EXPIRED_BEFORE_DISPATCH": {state: pb.CommandState_EXPIRED_BEFORE_DISPATCH, final: true},
	"a refusal":               {err: status.Error(codes.PermissionDenied, "API_KEY_READ_ONLY: no"), final: true},
}

func TestAStopAfterAnUnclearCloseIsUnknownNeverStopped(t *testing.T) {
	for _, how := range []string{"cancel", "close the object"} {
		for what, c := range answers {
			for _, after := range []int{1, 2, 3} { // after the first, between, after the last
				t.Run(fmt.Sprint(how, "/", what, "/after close ", after), func(t *testing.T) {
					t.Parallel()
					e, ctx := stopping(t, how, "PositionClose", onItsWay, after)
					e.lastClose = func(n int) (*pb.Command, error) {
						if n != after { // the others are clear
							return &pb.Command{State: pb.CommandState_COMPLETED, Operation: "PositionClose"}, nil
						}
						if c.err != nil {
							return nil, c.err
						}
						return &pb.Command{State: c.state, Operation: "PositionClose"}, nil
					}
					done, err := e.sugar.CloseAll(ctx)
					same(t, 3, len(done))
					same(t, after, e.count("PositionClose"))
					for i, result := range done {
						same(t, i < after, result.Attempted)
						same(t, i < after, len(result.ClientRequestID) == 32)
					}
					if c.final {
						plainStop(t, how, err)
						return
					}
					lost := lostTrade(t, nil, err)
					same(t, done[after-1].ClientRequestID, lost.ClientRequestID)
					same(t, "PositionClose", lost.Operation)
					same(t, false, errors.Is(err, context.Canceled), "code that ignores cancelled calls must not ignore it")
				})
			}
		}
	}
}

func TestAStopLaterStillNamesTheUnclearClose(t *testing.T) {
	e, ctx := stopping(t, "cancel", "PositionClose", onItsWay, 2)
	e.lastClose = func(n int) (*pb.Command, error) {
		if n == 1 {
			return &pb.Command{State: pb.CommandState_SUBMITTED, Operation: "PositionClose"}, nil
		}
		return &pb.Command{State: pb.CommandState_COMPLETED, Operation: "PositionClose"}, nil
	}
	done, err := e.sugar.CloseAll(ctx)
	same(t, done[0].ClientRequestID, lostTrade(t, nil, err).ClientRequestID)
	same(t, 2, e.count("PositionClose"))
}

func TestACloseThatIsCutByAStopIsUnknown(t *testing.T) {
	for _, how := range []string{"cancel", "close the object"} {
		for _, moment := range []string{beforeIt, atTheServer} {
			for _, call := range []int{1, 2, 3} {
				t.Run(fmt.Sprint(how, "/", moment, "/close ", call), func(t *testing.T) {
					t.Parallel()
					e, ctx := stopping(t, how, "PositionClose", moment, call)
					e.tradeState = pb.CommandState_COMPLETED
					done, err := e.sugar.CloseAll(ctx)
					lost := lostTrade(t, nil, err)
					same(t, done[call-1].ClientRequestID, lost.ClientRequestID)
					same(t, true, done[call-1].Attempted && done[call-1].Err != nil && (call == 3 || !done[call].Attempted))
					for _, earlier := range done[:call-1] {
						same(t, pb.CommandState_COMPLETED, earlier.Command.GetState(), "earlier results are kept")
					}
				})
			}
		}
	}
}

func TestAStopBeforeAnythingWasSentIsJustAStop(t *testing.T) {
	for _, how := range []string{"cancel", "close the object"} {
		for what, run := range map[string]func(*env, context.Context) error{
			"CloseAll": func(e *env, ctx context.Context) error { _, err := e.sugar.CloseAll(ctx); return err },
			"BuyMarketAndWait": func(e *env, ctx context.Context) error {
				_, err := e.sugar.BuyMarketAndWait(ctx, "EURUSD", "1")
				return err
			},
		} {
			t.Run(how+"/"+what, func(t *testing.T) {
				e, ctx := stopping(t, how, "OpenedOrders", onItsWay, 1)
				plainStop(t, how, run(e, ctx))
				same(t, 0, e.count("PositionClose")+e.count("OrderSend"))
			})
		}
	}
}

func TestAStopOfBuyMarketAndWaitAfterItWasSentIsUnknown(t *testing.T) {
	for _, how := range []string{"cancel", "close the object"} {
		for _, moment := range []string{beforeIt, atTheServer, onItsWay} {
			for what, c := range answers {
				if moment != onItsWay && what != "SUBMITTED" {
					continue // there is no answer
				}
				t.Run(fmt.Sprint(how, "/", moment, "/", what), func(t *testing.T) {
					t.Parallel()
					e, ctx := stopping(t, how, "OrderSend", moment, 1)
					e.tradeState = c.state
					if c.err != nil {
						e.tradeFailure, e.tradeDetail = status.Code(c.err), status.Convert(c.err).Message()
					}
					result, err := e.sugar.BuyMarketAndWait(ctx, "EURUSD", "1")
					if what == "a refusal" {
						same(t, "API_KEY_READ_ONLY", refused(t, err).Code, "the broker never got it")
						return
					}
					if what == "REJECTED" || what == "EXPIRED_BEFORE_DISPATCH" { // nothing was executed, and that is certain
						same(t, c.state, result.Command.State)
						if how == "cancel" {
							plainStop(t, how, err)
							same(t, result.Command.ClientRequestId, refused(t, err).ClientRequestID)
						} else {
							ok(t, err) // the answer is complete, and nothing more was asked
						}
						return
					}
					lost := lostTrade(t, nil, err)
					same(t, "OrderSend", lost.Operation)
					same(t, true, len(lost.ClientRequestID) == 32)
					if moment == onItsWay && c.err == nil {
						same(t, c.state, result.Command.State, "the answer is kept")
					}
					same(t, 0, e.count("GetCommand"), "nothing is asked after a stop")
				})
			}
		}
	}
}

func TestCloseAllStopsWhenTheContextEnds(t *testing.T) {
	e := start(t)
	ctx, cancel := context.WithCancel(e.ctx)
	e.lastClose = func(int) (*pb.Command, error) {
		return nil, nil
	}
	e.tradeDelay = 100 * time.Millisecond
	go func() {
		<-e.started
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	done, err := e.sugar.CloseAll(ctx)
	lostTrade(t, nil, err)
	same(t, 1, e.count("PositionClose"))
	same(t, true, done[0].Attempted && !done[1].Attempted && !done[2].Attempted)
	done, err = e.sugar.CloseAll(ctx)
	same(t, 0, len(done))
	same(t, "CANCELLED", refused(t, err).Code)
}
