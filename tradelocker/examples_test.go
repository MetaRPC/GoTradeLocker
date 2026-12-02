package tradelocker_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MetaRPC/GoTradeLocker/examples/demos"
	pb "github.com/MetaRPC/GoTradeLocker/package"
	"github.com/MetaRPC/GoTradeLocker/tradelocker"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The examples run from start to end against the fake service.

func printed(t *testing.T, out *bytes.Buffer, want string) {
	t.Helper()
	if !strings.Contains(out.String(), want) {
		t.Fatalf("%q is not in: %s", want, out)
	}
}

func TestTheQuickstartExample(t *testing.T) {
	e, out := start(t), &bytes.Buffer{}
	e.signIn()
	ok(t, demos.QuickStart(e.ctx, e.account, out))
	printed(t, out, "10000.12345678")
	printed(t, out, "equity not available")
}

func TestTheStreamingExample(t *testing.T) {
	e, out := start(t), &bytes.Buffer{}
	e.signIn()
	ok(t, demos.Streaming(e.ctx, e.account, out, time.Second))
	printed(t, out, "1.10001")
	printed(t, out, "stream ended")
}

func TestTheLowLevelExample(t *testing.T) {
	e, out := start(t), &bytes.Buffer{}
	e.signIn()
	ok(t, demos.LowLevel(e.ctx, e.account, out))
	printed(t, out, "fake")
}

// traded is an account without positions, on which a buy opens p9 and a close removes it.
func traded(t *testing.T) (*env, *bytes.Buffer) {
	e := start(t)
	e.signIn()
	e.positions, e.afterOrder = []*pb.Position{}, []*pb.Position{position("p9", "7", "buy", "500")}
	e.lastClose = func(int) (*pb.Command, error) {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.positions = []*pb.Position{}
		return nil, nil
	}
	return e, &bytes.Buffer{}
}

const warning = "WARNING: position p9 may still be open"

func TestTheTradingExampleProtectsAndClosesWhatItOpened(t *testing.T) {
	e, out := traded(t)
	ok(t, demos.Trading(e.ctx, e.account, out))
	printed(t, out, "position p9 has 500 of 1000 units")
	printed(t, out, "stop loss 0.99001: COMPLETED") // ten percent below the price
	printed(t, out, "close: COMPLETED")
	same(t, false, strings.Contains(out.String(), "WARNING"))
	same(t, "1000", last[*pb.PlaceOrderRequest](e.fake, "OrderSend").Quantity.Value)
	same(t, "p9 500", last[*pb.ClosePositionRequest](e.fake, "PositionClose").PositionId+" "+last[*pb.ClosePositionRequest](e.fake, "PositionClose").Quantity.Value)
	same(t, 1, e.count("PositionClose"))
}

func TestTheTradingExampleWarnsOnEveryWayOut(t *testing.T) {
	broken := status.Error(codes.PermissionDenied, "INSUFFICIENT_FUNDS: top up")
	for what, c := range map[string]struct {
		prepare func(*env)
		want    string
		closes  int
	}{
		"the close does not remove it": {func(e *env) { e.lastClose = nil }, warning, 1},
		"the close is refused": {func(e *env) {
			e.lastClose = func(int) (*pb.Command, error) { return nil, broken }
		}, warning, 1},
		"the close is lost": {func(e *env) {
			e.lastClose = func(int) (*pb.Command, error) { return nil, status.Error(codes.Unavailable, "") }
		}, warning, 1},
		"the close is rejected":     {func(e *env) { e.lastClose, e.rejectCloses = nil, true }, warning, 1},
		"protecting fails":          {func(e *env) { e.quoteFailure = broken }, "", 1},
		"no position appears":       {func(e *env) { e.afterOrder = nil }, "WARNING: a position may be open", 0},
		"the order is refused":      {func(e *env) { e.tradeFailure, e.tradeDetail = codes.PermissionDenied, "API_KEY_READ_ONLY: no" }, "", 0},
		"the order is rejected":     {func(e *env) { e.states = []pb.CommandState{pb.CommandState_REJECTED} }, "", 0},
		"the result cannot be read": {func(e *env) { e.pollFailures = []error{broken, broken, broken} }, "WARNING: a position may be open", 0},
	} {
		t.Run(what, func(t *testing.T) {
			e, out := traded(t)
			c.prepare(e)
			err := demos.Trading(e.ctx, e.account, out)
			printed(t, out, c.want)
			same(t, c.want != "", strings.Contains(out.String(), "WARNING"), out.String(), fmt.Sprint(err))
			same(t, c.closes, e.count("PositionClose"))
			same(t, 1, e.count("OrderSend"))
		})
	}
}

func TestTheTradingExampleLooksUpALostBuyAndClosesIt(t *testing.T) {
	e, out := traded(t)
	e.lostOrders = true
	ok(t, errorsOtherThan(demos.Trading(e.ctx, e.account, out), "TRADE_OUTCOME_UNKNOWN"))
	printed(t, out, "outcome of the buy: COMPLETED")
	printed(t, out, "close: COMPLETED")
	same(t, false, strings.Contains(out.String(), "WARNING"), out.String())
	same(t, 1, e.count("OrderSend"))
	same(t, 1, e.count("PositionClose"))

	e, out = traded(t)
	e.lostOrders, e.commandMissing = true, 99
	_ = demos.Trading(e.ctx, e.account, out)
	printed(t, out, "the service has no record of this trade")
	printed(t, out, "WARNING: a position may be open")
	same(t, 0, e.count("PositionClose"))
}

func TestTheTradingExampleNeverTakesAnotherTradesPosition(t *testing.T) {
	for what, c := range map[string]struct {
		prepare func(*env)
		want    string
	}{
		"the broker gave no position id": {func(e *env) {
			e.states, e.commandOrder = []pb.CommandState{pb.CommandState_SUBMITTED}, &pb.Order{Type: "limit"}
			e.afterOrder = []*pb.Position{position("other", "7", "buy", "1000")}
		}, "no position is known to belong to this order; 1 new or changed"},
		"more units than ordered": {func(e *env) { e.afterOrder = []*pb.Position{position("p9", "7", "buy", "5000")} }, "it is left as it is"},
		"the answer is lost, no id": {func(e *env) {
			e.lostOrders, e.states, e.commandOrder = true, []pb.CommandState{pb.CommandState_SUBMITTED}, &pb.Order{Type: "limit"}
			e.afterOrder = []*pb.Position{position("other", "7", "buy", "1000")}
		}, "no position is known to belong to this order"},
		"the answer is lost, more units": {func(e *env) {
			e.lostOrders = true
			e.afterOrder = []*pb.Position{position("p9", "7", "buy", "5000")}
		}, "it is left as it is"},
		"the answer is lost, the other side": {func(e *env) {
			e.lostOrders = true
			e.afterOrder = []*pb.Position{position("p9", "7", "sell", "500")}
		}, "it is left as it is"},
	} {
		t.Run(what, func(t *testing.T) {
			e, out := traded(t)
			c.prepare(e)
			_ = demos.Trading(e.ctx, e.account, out)
			printed(t, out, c.want)
			printed(t, out, "WARNING")
			same(t, 0, e.count("PositionClose")+e.count("PositionModify"), out.String())
			same(t, 1, e.count("OrderSend"))
		})
	}
}

func TestAHardStopWarnsFirstAndThenClosesAndDisconnectsAtOnce(t *testing.T) {
	for what, c := range map[string]struct {
		at      string
		prepare func(*env)
		closes  int
		want    string
	}{
		"while protecting":                     {"PositionModify", func(e *env) { e.modifyDelay = 3 * time.Second }, 1, warning},
		"while a slow stop loss is on its way": {"PositionModify", func(e *env) { e.modifyDelay = 20 * time.Second }, 1, warning},
		"while a slow close is on its way":     {"PositionClose", func(e *env) { e.closeDelay = 20 * time.Second }, 1, warning},
		"while the buy is on its way":          {"OrderSend", func(e *env) { e.tradeDelay = 300 * time.Millisecond }, 1, "WARNING: a position may be open"},
	} {
		t.Run(what, func(t *testing.T) {
			t.Parallel()
			e, _ := traded(t)
			c.prepare(e)
			ctx, stop := context.WithCancelCause(e.ctx)
			out := &stopper{at: "never printed"}
			go stopAt(e, c.at, func() { stop(demos.ErrHardStop) })
			began := time.Now()
			shared := &locked{out: out}
			err := demos.Trading(ctx, e.account, shared)
			took := time.Since(began)
			_, problem := e.account.DisconnectAll(ctx)
			ok(t, problem)
			shared.mu.Lock()
			defer shared.mu.Unlock()
			text := out.String()
			same(t, true, err != nil)
			same(t, true, took < 12*time.Second, "it takes too long", took.String())
			same(t, true, strings.Contains(text, c.want), text)
			if at := strings.Index(text, "close:"); at >= 0 && !strings.Contains(what, "slow close") {
				same(t, true, strings.Index(text, c.want) < at, "the warning about the position comes first", text)
			}
			same(t, c.closes, e.count("PositionClose"), text)
			same(t, 1, e.count("OrderSend"))
			same(t, 0, len(e.accounts), "still connected")
		})
	}
}

// stopAt stops when a trade has reached the service.
func stopAt(e *env, method string, stop func()) {
	for range e.started {
		if e.count(method) > 0 {
			stop()
			return
		}
	}
}

func TestADisconnectNeverOvertakesAClose(t *testing.T) {
	for what, c := range map[string]struct {
		at    string // the trade that is on its way when the stop comes
		stop  error
		waits time.Duration
		left  int // positions that stay open
	}{
		"hard stop while protecting":          {"PositionModify", demos.ErrHardStop, 800 * time.Millisecond, 0},
		"hard stop while closing":             {"PositionClose", demos.ErrHardStop, 800 * time.Millisecond, 0},
		"hard stop, the close waits too long": {"PositionModify", demos.ErrHardStop, 20 * time.Second, 1},
		"hard stop in a close that waits":     {"PositionClose", demos.ErrHardStop, 20 * time.Second, 1},
		"Ctrl+C while protecting":             {"PositionModify", context.Canceled, 800 * time.Millisecond, 0},
		"Ctrl+C while closing":                {"PositionClose", context.Canceled, 800 * time.Millisecond, 0},
	} {
		t.Run(what, func(t *testing.T) {
			t.Parallel()
			e, _ := traded(t)
			e.closeWaits = c.waits
			if c.at == "PositionModify" {
				e.modifyDelay = 3 * time.Second
			}
			ctx, stop := context.WithCancelCause(e.ctx)
			out := &stopper{at: "never printed"}
			go stopAt(e, c.at, func() { stop(c.stop) })
			shared := &locked{out: out}
			began := time.Now()
			_ = demos.Trading(ctx, e.account, shared)
			took := time.Since(began)
			_, err := e.account.DisconnectAll(ctx) // what WithAccount does at the end
			ok(t, err)
			shared.mu.Lock()
			defer shared.mu.Unlock()
			e.mu.Lock()
			defer e.mu.Unlock()
			same(t, c.left, len(e.positions), what, out.String())
			same(t, 1, e.calls["PositionClose"])
			same(t, 0, len(e.accounts), "still connected")
			if c.left > 0 {
				same(t, true, strings.Contains(out.String(), warning), out.String())
			}
			if c.stop == demos.ErrHardStop {
				same(t, true, took < 12*time.Second, "it takes too long", took.String())
			}
		})
	}
}

// locked is an output that several goroutines use.
type locked struct {
	mu  sync.Mutex
	out io.Writer
}

func (l *locked) Write(text []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.out.Write(text)
}

func errorsOtherThan(err error, text string) error {
	if err != nil && strings.Contains(err.Error(), text) {
		return nil
	}
	return err
}

func TestTheTradingExampleNeverTouchesAnOlderPosition(t *testing.T) {
	e, out := traded(t)
	e.positions = []*pb.Position{position("old", "7", "buy", "5000")}
	err := demos.Trading(e.ctx, e.account, out)
	same(t, true, err != nil && strings.Contains(err.Error(), "already a EURUSD position"))
	for _, name := range tradeNames {
		same(t, 0, e.count(name), name)
	}
	same(t, "", out.String())
}

// stopper cancels when a line is printed, as Ctrl+C would.
type stopper struct {
	bytes.Buffer
	at   string
	stop func()
}

func (s *stopper) Write(text []byte) (int, error) {
	if strings.Contains(string(text), s.at) {
		s.stop()
	}
	return s.Buffer.Write(text)
}

func TestTheTradingExampleStopsSafely(t *testing.T) {
	e, _ := traded(t) // while protecting: the position is closed
	ctx, cancel := context.WithCancel(e.ctx)
	out := &stopper{at: "position p9", stop: cancel}
	err := demos.Trading(ctx, e.account, out)
	same(t, true, errors.Is(err, context.Canceled))
	printed(t, &out.Buffer, "close: COMPLETED")
	same(t, false, strings.Contains(out.String(), "WARNING"), out.String())
	same(t, 1, e.count("PositionClose"))
	same(t, 0, e.count("PositionModify"))

	e, _ = traded(t) // before the buy: nothing is sent
	ctx, cancel = context.WithCancel(e.ctx)
	cancel()
	out = &stopper{at: "never printed"}
	same(t, true, demos.Trading(ctx, e.account, out) != nil)
	same(t, 0, e.count("OrderSend"))

	e, _ = traded(t) // while it looks at the positions, just before the buy: nothing is sent
	e.slowPositions = 200 * time.Millisecond
	for _, read := range []int{1, 2} {
		ctx, cancel = context.WithCancel(e.ctx)
		go func() {
			for range read {
				<-e.started
			}
			time.Sleep(50 * time.Millisecond)
			cancel()
		}()
		out = &stopper{at: "never printed"}
		same(t, true, demos.Trading(ctx, e.account, out) != nil)
		same(t, 0, e.count("OrderSend"))
		same(t, false, strings.Contains(out.String(), "WARNING"), out.String())
	}

	e, _ = traded(t) // while the buy is on its way: it is looked up and closed
	e.tradeDelay = 300 * time.Millisecond
	ctx, cancel = context.WithCancel(e.ctx)
	go func() {
		<-e.started
		cancel()
	}()
	out = &stopper{at: "never printed"}
	err = demos.Trading(ctx, e.account, out)
	same(t, true, err != nil)
	printed(t, &out.Buffer, "outcome of the buy: COMPLETED")
	printed(t, &out.Buffer, "close: COMPLETED")
	same(t, false, strings.Contains(out.String(), "WARNING"), out.String())
	same(t, 1, e.count("OrderSend"))
}

// broken is an output that is gone.
type broken struct{}

func (broken) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestAWarningIsSeenWhenTheOutputIsGone(t *testing.T) {
	e, _ := traded(t)
	e.lastClose = nil // the position stays open
	read, write, err := os.Pipe()
	ok(t, err)
	usual := os.Stderr
	os.Stderr = write
	err = demos.Trading(e.ctx, e.account, broken{})
	os.Stderr = usual
	ok(t, write.Close())
	text, readErr := io.ReadAll(read)
	ok(t, readErr)
	same(t, true, strings.Contains(string(text), warning), string(text), fmt.Sprint(err))
	same(t, 1, e.count("PositionClose"), "it closes all the same")
}

func TestTheProgramsCatchEverySignal(t *testing.T) {
	for file, texts := range map[string][]string{
		"../examples/main.go": {"signal.Ignore(syscall.SIGPIPE)", "os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)", "stop(demos.ErrHardStop)"},
		"../README.md":        {"signal.Ignore(syscall.SIGPIPE)", "os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)", "defer stop() // last of all"},
	} {
		content, err := os.ReadFile(file)
		ok(t, err)
		for _, text := range texts {
			same(t, true, strings.Contains(string(content), text), file, text)
		}
	}
	content, err := os.ReadFile("../README.md")
	ok(t, err)
	same(t, 1, strings.Count(string(content), "defer stop()"), "a second one would run before DisconnectAll")
}

func TestTheExamplesAlwaysDisconnect(t *testing.T) {
	e := startOnSocket(t)
	t.Setenv("MRPC_API_KEY", "key-1")
	t.Setenv("MRPC_GRPC_SERVER", "http://"+e.address)
	t.Setenv("TRADELOCKER_ACCOUNT_NUMBER", "1001")
	t.Setenv("TRADELOCKER_EMAIL", "a@example.com")
	t.Setenv("TRADELOCKER_PASSWORD", "secret")
	t.Setenv("TRADELOCKER_SERVER", "DEMO")
	out := &bytes.Buffer{}
	ok(t, demos.WithAccount(e.ctx, strings.NewReader(""), out, demos.QuickStart))
	printed(t, out, "demo account 1001")
	printed(t, out, "10000.12345678")
	same(t, 1, e.count("Disconnect"))
	same(t, e.header("Connect", "id"), e.header("Disconnect", "id"))
	failure := errors.New("the example failed")
	err := demos.WithAccount(e.ctx, strings.NewReader(""), out, func(context.Context, *tradelocker.TradeLockerAccount, io.Writer) error { return failure })
	same(t, true, errors.Is(err, failure))
	same(t, 2, e.count("Disconnect"))
	ctx, cancel := context.WithCancel(e.ctx)
	err = demos.WithAccount(ctx, strings.NewReader(""), out, func(context.Context, *tradelocker.TradeLockerAccount, io.Writer) error {
		cancel()
		return ctx.Err()
	})
	same(t, true, errors.Is(err, context.Canceled))
	same(t, 3, e.count("Disconnect"), "also when the caller cancelled")
	t.Setenv("MRPC_API_KEY", "")
	ok(t, demos.WithAccount(e.ctx, strings.NewReader(""), out, demos.QuickStart))
	printed(t, out, "this is a trial of about 15 minutes")
	same(t, 4, e.count("Disconnect"))
}

func TestTheExamplesUseDemoAccountsOnly(t *testing.T) {
	accounts := []*pb.ProviderAccount{{AccountId: "1", AccountNumber: "11", Live: true}, {AccountId: "2", AccountNumber: "22"}}
	t.Setenv("TRADELOCKER_ACCOUNT_NUMBER", "22")
	chosen, err := demos.Choose(t.Context(), accounts, strings.NewReader(""), &bytes.Buffer{})
	ok(t, err)
	same(t, "2", chosen.AccountId)
	t.Setenv("TRADELOCKER_ACCOUNT_NUMBER", "")
	chosen, err = demos.Choose(t.Context(), accounts, strings.NewReader("22\n"), &bytes.Buffer{})
	ok(t, err)
	same(t, "2", chosen.AccountId)
	stopping, stop := context.WithCancel(t.Context())
	stop()
	never, _ := io.Pipe()
	_, err = demos.Choose(stopping, accounts, never, &bytes.Buffer{})
	same(t, true, errors.Is(err, context.Canceled), "Ctrl+C while it waits for the number")
	for _, wanted := range []string{"11\n", "33\n", ""} {
		_, err = demos.Choose(t.Context(), accounts, strings.NewReader(wanted), &bytes.Buffer{})
		same(t, true, err != nil)
	}
	_, err = demos.Choose(t.Context(), accounts[:1], strings.NewReader("11\n"), &bytes.Buffer{})
	same(t, true, err != nil && strings.Contains(err.Error(), "live account"))
	_, err = demos.Choose(t.Context(), nil, strings.NewReader("11\n"), &bytes.Buffer{})
	same(t, true, err != nil && strings.Contains(err.Error(), "no accounts"))
	out := &bytes.Buffer{}
	_, _ = demos.Choose(t.Context(), accounts, strings.NewReader("22\n"), out)
	printed(t, out, "live account 11")
	printed(t, out, "demo account 22")
}
