package tradelocker_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/MetaRPC/GoTradeLocker/tradelocker"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAStreamReconnectsWhenTheServiceIsBrieflyAway(t *testing.T) {
	e := start(t)
	e.failStreams = 1
	var lost []tradelocker.Reconnect
	began := time.Now()
	for _, event := range e.quotes(2, func(r tradelocker.Reconnect) { lost = append(lost, r) }) {
		same(t, uint64(1), event.Sequence, "the sequence starts again")
		same(t, "7", event.Quote.SymbolId)
	}
	same(t, 2, e.count("OnQuotes"))
	same(t, 1, len(lost))
	same(t, "SERVICE_STARTING OnQuotes", lost[0].Reason.Code+" "+lost[0].Stream)
	same(t, true, time.Since(began) >= 490*time.Millisecond, "the first wait is 0.5 s")
}

func TestAStreamThatEndsNormallySubscribesAgain(t *testing.T) {
	e := start(t)
	e.endStreams = 2
	var lost []tradelocker.Reconnect
	began := time.Now()
	e.quotes(3, func(r tradelocker.Reconnect) { lost = append(lost, r) })
	same(t, 3, e.count("OnQuotes"))
	same(t, 2, len(lost))
	same(t, tradelocker.StreamEnded, lost[0].Reason.Code)
	same(t, "STREAM_ENDED", lost[1].Reason.Code)
	same(t, codes.OK, lost[0].Reason.StatusCode)
	same(t, true, time.Since(began) >= 980*time.Millisecond, "it waits 0.5 s each time")
}

func TestAStreamReconnectsWithoutACallback(t *testing.T) {
	e := start(t)
	e.failStreams, e.endStreams = 1, 1
	e.quotes(3, nil)
	same(t, 3, e.count("OnQuotes"))
}

func TestAQuoteStreamNeedsOneToTwentySymbols(t *testing.T) {
	e := start(t)
	many := strings.Split(strings.Repeat("7,", 20)+"7", ",")
	same(t, 21, len(many))
	for _, ids := range [][]string{nil, many, {"7", ""}} {
		values := 0
		for event, err := range e.account.OnQuotes(e.ctx, ids) {
			same(t, true, event == nil)
			notSent(t, err)
			values++
		}
		same(t, 1, values)
	}
	same(t, 0, e.total())
	for _, err := range e.account.OnQuotes(e.ctx, many[:20]) {
		ok(t, err)
		break
	}
	same(t, 1, e.count("OnQuotes"))
}

func TestAStreamSurvivesARestartOfTheServer(t *testing.T) {
	listener := listen(t)
	address := listener.Addr().String()
	e := startOn(t, listener, tradelocker.Options{}, "dns:///"+address)
	restarted := false
	for _, err := range e.account.OnAccount(e.ctx, func(tradelocker.Reconnect) {
		if restarted {
			return
		}
		again, err := net.Listen("tcp", address)
		ok(t, err)
		t.Cleanup(e.fake.serve(again).Stop)
		restarted = true
	}) {
		ok(t, err)
		if restarted {
			break
		}
		e.server.Stop()
	}
	same(t, 2, e.count("OnAccount"))
}

func TestAStreamStopsOnARealError(t *testing.T) {
	e := start(t)
	values := 0
	for event, err := range e.account.OnTrade(e.ctx) {
		same(t, true, event == nil)
		same(t, "INSUFFICIENT_FUNDS", refused(t, err).Code)
		same(t, codes.PermissionDenied, refused(t, err).StatusCode)
		values++
	}
	same(t, 1, values)
	same(t, 1, e.count("OnTrade"))
}

func TestAStreamCanBeStoppedByTheCaller(t *testing.T) {
	e := start(t)
	events := 0
	for _, err := range e.account.OnAccount(e.ctx) { // leaving the loop
		ok(t, err)
		if events++; events == 3 {
			break
		}
	}
	seen(t, e.ended)

	ctx, cancel := context.WithCancel(e.ctx) // cancelling the context
	for _, err := range e.account.OnAccount(ctx) {
		ok(t, err) // the caller's own end is not an error
		cancel()
	}
	cancel()
	seen(t, e.ended)
	for range e.account.OnAccount(ctx) {
		t.Fatal("a stream with an ended context has no values")
	}

	ctx, cancel = context.WithTimeout(e.ctx, 100*time.Millisecond) // a time limit
	defer cancel()
	for _, err := range e.account.OnAccount(ctx) {
		ok(t, err)
	}
	seen(t, e.ended)

	var end error
	for _, err := range e.account.OnAccount(e.ctx) { // closing the account
		if end = err; err == nil {
			_ = e.account.Close()
		}
	}
	same(t, true, errors.Is(end, tradelocker.ErrClosed))
	seen(t, e.ended)
	same(t, 4, e.count("OnAccount"))
}

func TestAStreamThatWaitsToReconnectCanBeStopped(t *testing.T) {
	e := start(t)
	e.failStreams = 1000
	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	began := time.Now()
	for _, err := range e.account.OnQuotes(ctx, []string{"7"}, func(tradelocker.Reconnect) { cancel() }) {
		ok(t, err)
	}
	same(t, true, time.Since(began) < 400*time.Millisecond, "it does not wait first")
	same(t, 1, e.count("OnQuotes"))
}

func TestAStreamOpensAgainAfterABrokenLinkOrABusyService(t *testing.T) {
	for _, failure := range []error{
		status.Error(codes.Internal, "stream reset"), status.Error(codes.Unknown, ""), status.Error(codes.Canceled, "the stream was reset"),
		status.Error(codes.ResourceExhausted, "too slow; reconnect"), status.Error(codes.ResourceExhausted, "AUTHORITY_BUSY: wait"),
		status.Error(codes.FailedPrecondition, "RATE_LIMITED"), status.Error(codes.FailedPrecondition, "ACCOUNT_RESYNCHRONIZATION_REQUIRED"),
		status.Error(codes.FailedPrecondition, "TRADE_HISTORY_OVERFLOW_RESYNCHRONIZE"),
	} {
		t.Run(failure.Error(), func(t *testing.T) {
			t.Parallel()
			e := start(t)
			e.streamFailures = []error{failure}
			told := 0
			e.quotes(1, func(tradelocker.Reconnect) { told++ })
			same(t, 1, told)
			same(t, 2, e.count("OnQuotes"))
		})
	}
}

func TestAStreamEndsAfterEveryOtherReason(t *testing.T) {
	for _, failure := range []error{
		status.Error(codes.Internal, "SOME_REASON: text"), status.Error(codes.Unknown, "SOME_REASON"), status.Error(codes.Canceled, "SOME_REASON: text"),
		status.Error(codes.PermissionDenied, "INSUFFICIENT_FUNDS: top up"), status.Error(codes.NotFound, "TERMINAL_INSTANCE_NOT_FOUND: connect again"),
		status.Error(codes.FailedPrecondition, "REAUTHENTICATION_REQUIRED"), status.Error(codes.Unauthenticated, ""), status.Error(codes.InvalidArgument, "no"),
	} {
		e := start(t)
		e.streamFailures = []error{failure}
		values := 0
		for _, err := range e.account.OnQuotes(e.ctx, []string{"7"}, func(tradelocker.Reconnect) { t.Fatal("it was opened again") }) {
			same(t, status.Code(failure), refused(t, err).StatusCode)
			values++
		}
		same(t, 1, values)
		same(t, 1, e.count("OnQuotes"))
	}
}

func TestTheWaitGrowsUntilAnEventArrives(t *testing.T) {
	e := start(t)
	down := status.Error(codes.Unavailable, "")
	e.streamFailures = []error{down, down}
	began := time.Now()
	e.quotes(1)
	same(t, true, time.Since(began) >= 1480*time.Millisecond, "0.5 s and then 1 s")
	same(t, 3, e.count("OnQuotes"))
}

func TestASilentStreamIsOpenedAgain(t *testing.T) {
	e := start(t)
	e.account.SetSilence(200 * time.Millisecond)
	e.silentStreams = 1
	var lost []tradelocker.Reconnect
	e.quotes(1, func(r tradelocker.Reconnect) { lost = append(lost, r) })
	same(t, 2, e.count("OnQuotes"))
	same(t, 1, len(lost))
	same(t, tradelocker.StreamSilent, lost[0].Reason.Code)
	// The time spent in the loop body is not silence.
	number := 0
	for _, err := range e.account.OnAccount(e.ctx, func(tradelocker.Reconnect) { t.Error("it was opened again") }) {
		ok(t, err)
		if number++; number == 1 {
			time.Sleep(500 * time.Millisecond)
		}
		if number == 100 {
			break
		}
	}
	same(t, 1, e.count("OnAccount"))
}

func TestASlowLoopGetsTheNewestEvents(t *testing.T) {
	e := start(t)
	number, before := 0, uint64(0)
	for event, err := range e.account.OnAccount(e.ctx) {
		ok(t, err)
		if number++; number == 1 {
			time.Sleep(500 * time.Millisecond) // about 100 events
			before = event.Sequence
			continue
		}
		same(t, true, event.Sequence > before+20, "the next event is a new one, not the one after")
		break
	}
	e.manyQuotes = 50
	got := map[string][]uint64{}
	number = 0
	for event, err := range e.account.OnQuotes(e.ctx, []string{"7", "8"}) {
		ok(t, err)
		got[event.Quote.SymbolId] = append(got[event.Quote.SymbolId], event.Sequence)
		if number++; number == 1 {
			time.Sleep(300 * time.Millisecond)
		}
		if number == 3 {
			break
		}
	}
	same(t, uint64(50), got["7"][len(got["7"])-1], "the newest price of the first symbol")
	same(t, uint64(50), got["8"][len(got["8"])-1], "and of the second")
}

func TestEverySymbolIsFreshInASlowLoop(t *testing.T) {
	e := start(t)
	e.endlessQuotes = true
	newest, number := uint64(0), 0
	symbols := map[string]int{}
	for event, err := range e.account.OnQuotes(e.ctx, []string{"7", "8", "9"}) {
		ok(t, err)
		symbols[event.Quote.SymbolId]++
		if number++; number > 3 {
			same(t, true, event.Sequence+8 > newest, "the price is not older than the one before", fmt.Sprint(event.Sequence, " after ", newest))
		}
		newest = max(newest, event.Sequence)
		if number == 12 {
			break
		}
		time.Sleep(80 * time.Millisecond)
	}
	same(t, true, symbols["7"] > 2 && symbols["8"] > 2 && symbols["9"] > 2, "no symbol is left out")
}

func TestStreamsLeaveNoGoroutines(t *testing.T) {
	e := start(t)
	_, err := e.account.Symbols(e.ctx)
	ok(t, err)
	before := runtime.NumGoroutine()
	for number := range 60 {
		ctx, cancel := context.WithCancel(e.ctx)
		for _, err := range e.account.OnAccount(ctx) {
			ok(t, err)
			if number%2 == 0 {
				break
			}
			cancel()
		}
		cancel()
	}
	for until := time.Now().Add(3 * time.Second); runtime.NumGoroutine() > before+3 && time.Now().Before(until); {
		time.Sleep(20 * time.Millisecond)
	}
	same(t, true, runtime.NumGoroutine() <= before+3, "goroutines", fmt.Sprint(before, " -> ", runtime.NumGoroutine()))
}

func TestTheTimeLimitOfTheCallerIsNotAnErrorEvenWhenTheServiceSeesItFirst(t *testing.T) {
	e := start(t)
	over := status.Error(codes.DeadlineExceeded, "Request cancelled")
	e.streamFailures = []error{over, over}
	ctx, cancel := context.WithTimeout(e.ctx, 900*time.Millisecond)
	defer cancel()
	for range e.account.OnQuotes(ctx, []string{"7"}) {
		t.Fatal("the end of the caller's time has no value")
	}
	// The same answer when the caller has plenty of time is an error.
	values := 0
	for _, err := range e.account.OnQuotes(e.ctx, []string{"7"}) {
		same(t, "DEADLINE_EXCEEDED", refused(t, err).Code)
		values++
	}
	same(t, 1, values)
	same(t, 2, e.count("OnQuotes"))
}

func TestAMistakeInTheCallbackDoesNotEndTheStream(t *testing.T) {
	e := start(t)
	e.failStreams = 1
	told := false
	e.quotes(2, func(tradelocker.Reconnect) { panic("a mistake") }, func(tradelocker.Reconnect) { told = true })
	same(t, true, told, "the other callback is told too")
}

func TestAStreamStaysOnItsConnection(t *testing.T) {
	e := start(t)
	e.signIn()
	one := e.account.ID()
	e.failStreams = 1
	events := e.account.OnQuotes(e.ctx, []string{"7"})
	_, err := e.account.Connect(e.ctx, "43")
	ok(t, err)
	number := 0
	for _, err := range events {
		ok(t, err)
		same(t, one, e.header("OnQuotes", "id"))
		if number++; number == 2 {
			break
		}
	}
	same(t, 2, e.count("OnQuotes"))
}
