package tradelocker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/MetaRPC/GoTradeLocker/package"
	"github.com/MetaRPC/GoTradeLocker/tradelocker"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

var guid = regexp.MustCompile("^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")

const ownID = "0f8fad5b-d9cb-469f-a165-708677289511"

func TestSignInSendsTheKeyWithoutAnIDAndConnectSetsTheID(t *testing.T) {
	e := start(t)
	e.signIn()
	same(t, "key-1", e.header("Authenticate", "apikey"))
	same(t, "", e.header("Authenticate", "id"))
	same(t, e.account.ID(), e.header("Connect", "id"))
	sent := last[*pb.AuthenticationRequest](e.fake, "Authenticate")
	same(t, "a@example.com secret DEMO", sent.Email+" "+sent.Password+" "+sent.Server)
	same(t, "grant-1", e.account.GrantID())
	same(t, true, guid.MatchString(e.account.ID()))
	balance, err := e.service.Balance(e.ctx)
	ok(t, err)
	same(t, "10000.12345678", balance)
	equity, err := e.service.Equity(e.ctx)
	ok(t, err)
	same(t, "", equity, "a missing value is empty, not zero")
	same(t, e.account.ID(), e.header("AccountSummary", "id"))
	same(t, "key-1", e.header("AccountSummary", "apikey"))
}

func TestTheIDGoesWithTradesAndStreamsButNeverWithASignIn(t *testing.T) {
	e := start(t)
	e.signIn()
	_, err := e.sugar.BuyMarket(e.ctx, "EURUSD", "1000")
	ok(t, err)
	same(t, e.account.ID(), e.header("OrderSend", "id"))
	e.quotes(1)
	same(t, e.account.ID(), e.header("OnQuotes", "id"))
	// Not even when the caller's context carries one.
	ctx := metadata.AppendToOutgoingContext(e.ctx, "id", "other", "apikey", "other")
	_, err = e.account.Authenticate(ctx, &pb.AuthenticationRequest{})
	ok(t, err)
	same(t, "", e.header("Authenticate", "id"))
	same(t, "key-1", e.header("Authenticate", "apikey"))
}

func TestConnectMakesANewIDEachTimeAndKeepsEveryOpenConnection(t *testing.T) {
	e := start(t)
	e.signIn()
	one := e.account.ID()
	_, err := e.account.Connect(e.ctx, "43")
	ok(t, err)
	two := e.account.ID()
	same(t, true, one != two && guid.MatchString(one) && guid.MatchString(two))
	same(t, true, slices.Equal([]string{one, two}, e.account.ConnectionIDs()))
	ok(t, e.account.DisconnectID(e.ctx, one))
	same(t, one, e.header("Disconnect", "id"))
	same(t, true, slices.Equal([]string{two}, e.account.ConnectionIDs()))
	ok(t, e.account.Disconnect(e.ctx))
	same(t, two, e.header("Disconnect", "id"))
	same(t, 0, len(e.account.ConnectionIDs()))
	_, err = e.account.Connect(e.ctx, "42")
	ok(t, err)
	_, err = e.account.Connect(e.ctx, "43")
	ok(t, err)
	failed, err := e.account.DisconnectAll(e.ctx)
	ok(t, err)
	same(t, 0, len(failed)+len(e.account.ConnectionIDs()))
	same(t, 4, e.count("Disconnect"))
}

func TestAnIDOfTheCallerIsSentOnEveryConnect(t *testing.T) {
	listener := listen(t)
	own := startOn(t, listener, tradelocker.Options{APIKey: "key-1", ID: ownID}, "dns:///"+listener.Addr().String())
	same(t, ownID, own.account.ID())
	_, err := own.account.Authenticate(own.ctx, &pb.AuthenticationRequest{})
	ok(t, err)
	same(t, "", own.header("Authenticate", "id"))
	for range 2 {
		_, err = own.account.Connect(own.ctx, "42")
		ok(t, err)
		same(t, ownID, own.header("Connect", "id"))
	}
	same(t, true, slices.Equal([]string{ownID}, own.account.ConnectionIDs()))
}

func TestAConnectThatLostItsAnswerIsRepeatedWithTheSameID(t *testing.T) {
	for _, code := range lostCodes {
		e := start(t)
		e.connectFails = code
		_, err := e.account.ConnectWithGrant(e.ctx, "42", "grant-1")
		failure := refused(t, err)
		tried := e.header("Connect", "id")
		same(t, 1, e.count("Connect"), "the SDK does not repeat it")
		same(t, tried, failure.ConnectionID)
		same(t, true, slices.Equal([]string{tried}, e.account.ConnectionIDs()), "it may be open")
		same(t, "", e.account.ID())
		e.connectFails = codes.OK
		_, err = e.account.ConnectWithGrant(e.ctx, "43", "grant-1")
		ok(t, err)
		same(t, false, tried == e.header("Connect", "id"), "another account is another connection")
		_, err = e.account.ConnectWithGrant(e.ctx, "42", "grant-1")
		ok(t, err)
		same(t, tried, e.account.ID())
		_, err = e.account.ConnectWithGrant(e.ctx, "42", "grant-1")
		ok(t, err)
		same(t, false, tried == e.account.ID(), "only the repeat has the same id")
	}
}

func TestATrialUsesTheIDOfTheService(t *testing.T) {
	listener := listen(t)
	t.Setenv("MRPC_API_KEY", "")
	e := startOn(t, listener, tradelocker.Options{}, "dns:///"+listener.Addr().String())
	same(t, true, e.account.IsTrial())
	e.signIn()
	same(t, connectionID, e.account.ID())
	same(t, true, slices.Equal([]string{connectionID}, e.account.ConnectionIDs()))
	same(t, false, start(t).account.IsTrial())
}

func TestAContextCanNameTheConnection(t *testing.T) {
	e := start(t)
	e.signIn()
	one := e.account.ID()
	ctx := e.account.OnConnection(e.ctx, one)
	_, err := e.account.Connect(ctx, "43")
	ok(t, err)
	same(t, false, one == e.header("Connect", "id"), "Connect is a new connection")
	_, err = e.account.AccountSummary(ctx)
	ok(t, err)
	same(t, one, e.header("AccountSummary", "id"))
	_, err = e.account.GetCommand(ctx, "OrderSend", "request-1")
	ok(t, err)
	same(t, one, e.header("GetCommand", "id"))
	_, err = e.account.AccountSummary(e.ctx)
	ok(t, err)
	same(t, e.account.ID(), e.header("AccountSummary", "id"))
	other := start(t)
	_, err = other.account.AccountSummary(ctx)
	ok(t, err)
	same(t, "", other.header("AccountSummary", "id"), "the connection of one object is not used by another")
}

func TestAReadStaysOnItsConnection(t *testing.T) {
	e := start(t)
	e.signIn()
	one := e.account.ID()
	e.failReads = 1
	done := make(chan error)
	go func() {
		_, err := e.account.Symbols(e.ctx)
		done <- err
	}()
	for e.count("Symbols") == 0 {
		time.Sleep(time.Millisecond)
	}
	_, err := e.account.Connect(e.ctx, "43")
	ok(t, err)
	ok(t, <-done)
	same(t, 2, e.count("Symbols"))
	same(t, one, e.header("Symbols", "id"), "the second try too")
}

func TestSymbolsBelongToTheirConnection(t *testing.T) {
	e := start(t)
	e.signIn()
	one := e.account.ID()
	_, err := e.sugar.BuyMarket(e.ctx, "EURUSD", "1")
	ok(t, err)
	same(t, "7", last[*pb.PlaceOrderRequest](e.fake, "OrderSend").SymbolId)
	_, err = e.account.Connect(e.ctx, "43")
	ok(t, err)
	_, err = e.sugar.BuyMarket(e.ctx, "EURUSD", "1")
	ok(t, err)
	same(t, "99", last[*pb.PlaceOrderRequest](e.fake, "OrderSend").SymbolId, "7 is gold on this account")
	instrument, err := e.service.Symbol(e.account.OnConnection(e.ctx, one), "EURUSD")
	ok(t, err)
	same(t, "7", instrument.Id)
	same(t, 2, e.count("Symbols"), "one list per connection")
}

func TestASymbolIsFoundExactlyOrNotAtAll(t *testing.T) {
	e := start(t)
	for name, id := range map[string]string{"EURUSD": "7", "eurusd": "7", "7": "7", "Dup": "20", "DUP": "21", "20": "20", "22": "22", "25": "24", "aB": "aB"} {
		instrument, err := e.service.Symbol(e.ctx, name)
		ok(t, err)
		same(t, id, instrument.Id, name)
	}
	same(t, 1, e.count("Symbols"))
	for _, name := range []string{"dup", "Twice", "twice"} {
		_, err := e.sugar.BuyMarket(e.ctx, name, "1")
		same(t, "SYMBOL_AMBIGUOUS", refused(t, err).Code, name)
	}
	for _, name := range []string{"AB", "NOPE"} { // an id is never matched in another case
		_, err := e.sugar.BuyMarket(e.ctx, name, "1")
		same(t, "SYMBOL_NOT_FOUND", refused(t, err).Code, name)
	}
	same(t, 3, e.count("Symbols"), "a miss reads the list once more")
	same(t, 0, e.count("OrderSend"))
}

func TestAnEmptySymbolListIsNotKept(t *testing.T) {
	e := start(t)
	e.noSymbols = 1
	_, err := e.service.Symbol(e.ctx, "EURUSD")
	same(t, "SYMBOL_NOT_FOUND", refused(t, err).Code)
	_, err = e.service.Symbol(e.ctx, "EURUSD")
	ok(t, err)
	same(t, 2, e.count("Symbols"))
}

func TestALimitOfNothingIsAThousand(t *testing.T) {
	e := start(t)
	day := &pb.HistoryRequest{FromMs: 1, ToMs: 2}
	_, err := e.account.History(e.ctx, day)
	ok(t, err)
	same(t, int32(1000), last[*pb.HistoryRequest](e.fake, "History").Limit)
	same(t, int32(0), day.Limit, "the caller's request is not changed")
	_, err = e.account.Bars(e.ctx, &pb.BarsRequest{SymbolId: "7", Period: "M1"})
	ok(t, err)
	same(t, int32(1000), last[*pb.BarsRequest](e.fake, "Bars").Limit)
	_, err = e.account.Bars(e.ctx, &pb.BarsRequest{SymbolId: "7", Period: "M1", Limit: 5})
	ok(t, err)
	same(t, int32(5), last[*pb.BarsRequest](e.fake, "Bars").Limit)
}

func TestTheTimeLimitIsForAllTriesTogether(t *testing.T) {
	listener := listen(t)
	e := startOn(t, listener, tradelocker.Options{CallTimeout: 400 * time.Millisecond}, "dns:///"+listener.Addr().String())
	e.failReads = 5
	began := time.Now()
	_, err := e.account.Symbols(e.ctx)
	same(t, "SERVICE_STARTING", refused(t, err).Code)
	same(t, true, time.Since(began) < 700*time.Millisecond)
	same(t, 2, e.count("Symbols"))
}

func TestARefusedConnectKeepsTheReasonAndIsNotRetried(t *testing.T) {
	e := start(t)
	_, err := e.account.ConnectWithGrant(e.ctx, "42", "wrong")
	failure := refused(t, err)
	same(t, "GRANT_NOT_FOUND", failure.Code)
	same(t, codes.NotFound, failure.StatusCode)
	same(t, "GRANT_NOT_FOUND: sign in again", failure.Message)
	same(t, "GRANT_NOT_FOUND: sign in again", failure.Error())
	same(t, 1, e.count("Connect"))
	same(t, "", e.account.ID()+e.account.GrantID())
	same(t, 0, len(e.account.ConnectionIDs()), "a refused Connect opened nothing")
	_, err = e.account.ConnectWithGrant(e.ctx, "empty", "grant-1")
	same(t, "EMPTY_REPLY", refused(t, err).Code)
	same(t, "", e.account.ID()+e.account.GrantID())
}

func TestSignInAndConnectionCallsAreSentOnce(t *testing.T) {
	e := start(t)
	e.failAll = codes.Unavailable
	_, authenticate := e.account.Authenticate(e.ctx, &pb.AuthenticationRequest{})
	_, connect := e.account.Connect(e.ctx, "42")
	_, reconnect := e.account.Reconnect(e.ctx, true)
	disconnect := e.account.Disconnect(e.ctx)
	for name, err := range map[string]error{"Authenticate": authenticate, "Connect": connect, "Reconnect": reconnect, "Disconnect": disconnect} {
		same(t, "SERVICE_STARTING", refused(t, err).Code, name)
		same(t, 1, e.count(name), name)
	}
}

func TestABlankKeyNeverReachesTheService(t *testing.T) {
	for _, c := range []struct{ given, environment, want string }{
		{"  ", " ", "TRIAL"}, {"", "", "TRIAL"}, {"", " from-env ", "from-env"}, {" mine ", "from-env", "mine"},
	} {
		key, err := tradelocker.ResolveKey(c.given, c.environment)
		ok(t, err)
		same(t, c.want, key)
	}
	for _, bad := range []string{"a\nb", "café"} {
		_, err := tradelocker.ResolveKey(bad, "")
		notSent(t, err)
	}
	t.Setenv("MRPC_API_KEY", "  ")
	account, err := tradelocker.NewTradeLockerAccount(tradelocker.Options{})
	ok(t, err)
	defer account.Close()
	same(t, "TRIAL", account.APIKey())
	same(t, "tl.mrpc.pro:443", account.GRPCServer())
	t.Setenv("MRPC_API_KEY", "from-env")
	second, err := tradelocker.NewTradeLockerAccount(tradelocker.Options{})
	ok(t, err)
	defer second.Close()
	same(t, "from-env", second.APIKey())
	_, err = tradelocker.NewTradeLockerAccount(tradelocker.Options{ID: "not-a-guid"})
	notSent(t, err)
	_, err = tradelocker.NewTradeLockerAccount(tradelocker.Options{CallTimeout: -1})
	notSent(t, err)
}

func TestTheServerAddressIsChecked(t *testing.T) {
	for given, want := range map[string]string{"": "tl.mrpc.pro:443", "h:1": "h:1", "https://h": "h:443", "https://h:5/": "h:5", " h ": "h:443", "[::1]": "[::1]:443",
		"127.0.0.1:5": "127.0.0.1:5"} {
		got, secure, err := tradelocker.ParseServer(given)
		ok(t, err)
		same(t, want, got)
		same(t, true, secure)
	}
	for given, want := range map[string]string{"http://127.0.0.1:5": "127.0.0.1:5", "http://localhost:5/": "localhost:5", "HTTP://[::1]:5": "[::1]:5", "http://127.0.0.1": "127.0.0.1:80"} {
		got, secure, err := tradelocker.ParseServer(given)
		ok(t, err)
		same(t, want, got)
		same(t, false, secure, "no TLS for a test server on this computer")
	}
	for _, bad := range []string{"https://", "h/path", "user@h:1", "http://h:1", "http://10.0.0.1:1", "http://127.1:1", "http://localhost.example.com:1", "http://127.0.0.1@h:1", "http://",
		"unix:///x", "h:1 h:2", "h:123456"} {
		_, err := tradelocker.NewTradeLockerAccount(tradelocker.Options{GRPCServer: bad})
		notSent(t, err)
	}
}

func TestATestServerOnThisComputerNeedsNoTLS(t *testing.T) {
	e := startOnSocket(t)
	account, err := tradelocker.NewTradeLockerAccount(tradelocker.Options{APIKey: "key-2", GRPCServer: "http://" + e.address})
	ok(t, err)
	defer account.Close()
	_, err = account.GetCapabilities(e.ctx)
	ok(t, err)
	same(t, "key-2", e.header("GetCapabilities", "apikey"))
}

func TestEmptyIDsAreRefusedBeforeAnythingIsSent(t *testing.T) {
	e := start(t)
	_, connect := e.account.Connect(e.ctx, "")
	_, info := e.account.SymbolInfo(e.ctx, "")
	_, quote := e.account.Quote(e.ctx, "")
	_, margin := e.account.RequiredMargin(e.ctx, nil)
	_, bars := e.account.Bars(e.ctx, &pb.BarsRequest{Period: "M1"})
	_, operation := e.account.GetCommand(e.ctx, "", "request-1")
	_, command := e.account.GetCommand(e.ctx, "OrderSend", "")
	for _, err := range []error{connect, info, quote, margin, bars, operation, command} {
		notSent(t, err)
	}
	same(t, 0, e.total())
}

func TestAClosedAccountIsNotOpenedAgain(t *testing.T) {
	e := start(t)
	ok(t, e.account.Close())
	ok(t, e.account.Close())
	_, err := e.account.Symbols(e.ctx)
	same(t, true, errors.Is(err, tradelocker.ErrClosed))
	same(t, "CLIENT_CLOSED", refused(t, err).Code)
	for _, send := range trades(e.account) {
		_, err := send(e.ctx)
		same(t, true, errors.Is(err, tradelocker.ErrClosed), "nothing was sent, so the outcome is known")
		same(t, true, refused(t, err).ClientRequestID != "")
	}
	for _, err := range e.account.OnAccount(e.ctx) {
		same(t, true, errors.Is(err, tradelocker.ErrClosed))
	}
	same(t, 0, e.total())
}

func TestNothingPrintedHoldsASecret(t *testing.T) {
	e := start(t)
	e.signIn()
	_, err := e.service.Symbol(e.ctx, "EURUSD")
	ok(t, err)
	e.tradeFailure = codes.Unavailable
	_, lost := e.sugar.BuyMarket(e.ctx, "EURUSD", "1")
	e.tradeFailure = codes.PermissionDenied
	_, refusedOrder := e.sugar.BuyMarket(e.ctx, "EURUSD", "1")
	var unknown *tradelocker.TradeOutcomeUnknownError
	var plain *tradelocker.APIError
	same(t, true, errors.As(lost, &unknown) && errors.As(refusedOrder, &plain))
	id := e.account.ID()
	for what, object := range map[string]any{
		"account": e.account, "service": e.service, "sugar": e.sugar, "lost": lost, "refused": refusedOrder, "lost value": *unknown, "refused value": *plain,
		"options": tradelocker.Options{APIKey: "key-1", ID: id}, "options pointer": &tradelocker.Options{APIKey: "key-1", ID: id},
		"stream": e.account.OnQuotes(e.ctx, []string{"7"}), "reconnect": tradelocker.Reconnect{Stream: "OnTrade", Reason: plain},
		"close result": tradelocker.CloseResult{Err: lost}, "market result": &tradelocker.MarketResult{}, "context": e.account.OnConnection(e.ctx, id),
	} {
		for _, form := range []string{"%v", "%+v", "%#v", "%s"} {
			text := fmt.Sprintf(form, object)
			for _, secret := range []string{"key-1", "grant-1", id, id[:13], "secret", "refresh"} {
				same(t, false, strings.Contains(text, secret), what, form, secret, text)
			}
		}
	}
}

func TestErrorsSurviveJSON(t *testing.T) {
	e := start(t)
	e.signIn()
	e.tradeFailure = codes.Unavailable
	command, err := e.sugar.BuyMarket(e.ctx, "EURUSD", "1")
	lost := lostTrade(t, command, err)
	text, err := json.Marshal(lost)
	ok(t, err)
	var again tradelocker.TradeOutcomeUnknownError
	ok(t, json.Unmarshal(text, &again))
	same(t, lost.Error()+lost.Operation+lost.ClientRequestID+lost.ConnectionID+lost.Code, again.Error()+again.Operation+again.ClientRequestID+again.ConnectionID+again.Code)
	same(t, lost.StatusCode, again.StatusCode)
	command, err = e.service.ResolveOutcome(e.ctx, &again)
	ok(t, err)
	same(t, pb.CommandState_COMPLETED, command.State)
}

func fixed(t *testing.T) *env {
	listener := listen(t)
	return startOn(t, listener, tradelocker.Options{APIKey: "key-1", ID: ownID}, "dns:///"+listener.Addr().String())
}

func TestAReusedIDIsANewConnection(t *testing.T) {
	e := fixed(t)
	e.signIn()
	_, err := e.sugar.BuyMarket(e.ctx, "EURUSD", "1")
	ok(t, err)
	same(t, "7", last[*pb.PlaceOrderRequest](e.fake, "OrderSend").SymbolId)
	before := e.account.OnConnection(e.ctx, ownID)
	events := e.account.OnAccount(e.ctx)
	ok(t, e.account.Disconnect(e.ctx))
	_, err = e.account.Connect(e.ctx, "43")
	ok(t, err)
	same(t, ownID, e.account.ID())
	_, err = e.sugar.BuyMarket(e.ctx, "EURUSD", "1")
	ok(t, err)
	same(t, "99", last[*pb.PlaceOrderRequest](e.fake, "OrderSend").SymbolId, "7 is gold on this account")
	// What was started before must not go on, on the other account.
	_, err = e.account.OrderCancel(before, &pb.CancelOrderRequest{OrderId: "o1"})
	same(t, "CONNECTION_CLOSED", refused(t, err).Code)
	_, err = e.service.Symbol(before, "EURUSD")
	same(t, "CONNECTION_CLOSED", refused(t, err).Code)
	for _, err := range events {
		same(t, "CONNECTION_CLOSED", refused(t, err).Code)
	}
	same(t, 0, e.count("OrderCancel")+e.count("OnAccount"))
}

func TestARunningStreamEndsWhenItsIDIsReused(t *testing.T) {
	e := fixed(t)
	e.signIn()
	number, end := 0, error(nil)
	for _, err := range e.account.OnAccount(e.ctx) {
		if end = err; err != nil {
			break
		}
		if number++; number == 2 {
			ok(t, e.account.Disconnect(e.ctx))
			_, err := e.account.Connect(e.ctx, "43")
			ok(t, err)
		}
	}
	same(t, "CONNECTION_CLOSED", refused(t, end).Code)
	same(t, 2, number)
	seen(t, e.ended)
}

func TestAnIDThatMovesToAnotherAccountIsDeadFromTheStart(t *testing.T) {
	for what, lostAnswer := range map[string]bool{"the answer comes late": false, "the answer is lost": true} {
		t.Run(what, func(t *testing.T) {
			e := fixed(t)
			e.signIn()
			before := e.account.OnConnection(e.ctx, ownID)
			events := e.account.OnAccount(e.ctx)
			ok(t, e.account.Disconnect(e.ctx))
			// Started after the Disconnect, but before the Connect to another account.
			between := e.account.OnConnection(e.ctx, ownID)
			e.connectSlow = 300 * time.Millisecond
			if lostAnswer {
				e.connectFails = codes.Unavailable
			}
			done := make(chan error)
			go func() {
				_, err := e.account.Connect(e.ctx, "43")
				done <- err
			}()
			seen(t, e.started) // the service has moved the id already
			for _, ctx := range []context.Context{before, between} {
				_, err := trades(e.account)["OrderSend"](ctx)
				same(t, "CONNECTION_CLOSED", refused(t, err).Code)
			}
			same(t, lostAnswer, <-done != nil)
			for _, ctx := range []context.Context{before, between} {
				_, err := trades(e.account)["OrderSend"](ctx)
				same(t, "CONNECTION_CLOSED", refused(t, err).Code)
			}
			for _, err := range events {
				same(t, "CONNECTION_CLOSED", refused(t, err).Code)
			}
			same(t, 0, e.count("OrderSend")+e.count("OnAccount"))
		})
	}
}

func spellings() map[string]string {
	return map[string]string{"lower case": ownID, "upper case": strings.ToUpper(ownID), "no dashes": strings.ReplaceAll(ownID, "-", ""),
		"upper case, no dashes": strings.ToUpper(strings.ReplaceAll(ownID, "-", ""))}
}

func TestAnIDHasOneSpelling(t *testing.T) {
	for what, spelled := range spellings() {
		t.Run(what, func(t *testing.T) {
			listener := listen(t)
			e := startOn(t, listener, tradelocker.Options{APIKey: "key-1", ID: spelled}, "dns:///"+listener.Addr().String())
			same(t, ownID, e.account.ID())
			e.signIn()
			same(t, ownID, e.header("Connect", "id"))
			same(t, ownID, e.account.ID())
			_, err := e.account.AccountSummary(e.account.OnConnection(e.ctx, spelled))
			ok(t, err)
			same(t, ownID, e.header("AccountSummary", "id"))
			_, err = e.service.ResolveOutcome(e.ctx, tradelocker.NewTradeOutcomeUnknown("OrderSend", "request-1", spelled))
			ok(t, err)
			same(t, ownID, e.header("GetCommand", "id"))
			before := e.account.OnConnection(e.ctx, spelled)
			ok(t, e.account.DisconnectID(e.ctx, spelled))
			same(t, ownID, e.header("Disconnect", "id"))
			same(t, 0, len(e.account.ConnectionIDs()))
			// A Connect to another account whose answer comes late, and then one whose answer is lost.
			for _, lost := range []codes.Code{codes.OK, codes.Unavailable} {
				e.connectSlow, e.connectFails = 200*time.Millisecond, lost
				done := make(chan struct{})
				go func() {
					defer close(done)
					_, _ = e.account.Connect(e.ctx, "43")
				}()
				seen(t, e.started)
				_, err = trades(e.account)["OrderSend"](before)
				same(t, "CONNECTION_CLOSED", refused(t, err).Code)
				<-done
				_, err = trades(e.account)["OrderSend"](before)
				same(t, "CONNECTION_CLOSED", refused(t, err).Code)
				ok(t, e.account.Disconnect(e.ctx))
			}
			same(t, 0, e.count("OrderSend"))
		})
	}
}

func TestASavedLostTradeHasOneSpellingToo(t *testing.T) {
	e := start(t)
	saved := &tradelocker.TradeOutcomeUnknownError{Operation: "OrderSend"} // read from a file, not made by the SDK
	saved.ClientRequestID, saved.ConnectionID = "request-1", strings.ToUpper(ownID)
	_, err := e.service.ResolveOutcome(e.ctx, saved)
	ok(t, err)
	same(t, ownID, e.header("GetCommand", "id"))
}

func TestARequestIDStaysAsItIs(t *testing.T) {
	e := start(t) // the service tells upper and lower case apart
	_, err := e.account.OrderCancel(e.ctx, &pb.CancelOrderRequest{OrderId: "o1", ClientRequestId: "Signal-ABC"})
	ok(t, err)
	same(t, "Signal-ABC", last[*pb.CancelOrderRequest](e.fake, "OrderCancel").ClientRequestId)
}

func TestARefusedMoveHarmsNothing(t *testing.T) {
	e := fixed(t)
	e.signIn()
	before := e.account.OnConnection(e.ctx, ownID)
	number := 0
	for _, err := range e.account.OnAccount(e.ctx) {
		ok(t, err)
		if number++; number == 2 {
			_, err := e.account.Connect(e.ctx, "43")
			same(t, "CONNECTION_ID_IN_USE", refused(t, err).Code)
		}
		if number == 4 {
			break
		}
	}
	_, err := trades(e.account)["OrderSend"](before)
	ok(t, err)
}

func TestAConnectionOfAnEarlierRunIsClosedToo(t *testing.T) {
	e := fixed(t)
	e.signIn()
	for what, use := range map[string]func(*tradelocker.TradeLockerAccount){
		"checked":     func(a *tradelocker.TradeLockerAccount) { _, err := a.ConnectByToken(e.ctx); ok(t, err) },
		"repaired":    func(a *tradelocker.TradeLockerAccount) { _, err := a.Reconnect(e.ctx, false); ok(t, err) },
		"only used":   func(a *tradelocker.TradeLockerAccount) { _, err := a.AccountSummary(e.ctx); ok(t, err) },
		"only traded": func(a *tradelocker.TradeLockerAccount) { _, err := trades(a)["PositionClose"](e.ctx); ok(t, err) },
		"only a stream": func(a *tradelocker.TradeLockerAccount) {
			for _, err := range a.OnAccount(e.ctx) {
				ok(t, err)
				break
			}
		},
		"only a failed read": func(a *tradelocker.TradeLockerAccount) {
			e.quoteFailure = status.Error(codes.Internal, "")
			_, err := a.Quote(e.ctx, "7")
			refused(t, err)
			e.quoteFailure = nil
		},
		"only a lost trade": func(a *tradelocker.TradeLockerAccount) {
			e.tradeFailure = codes.Unavailable
			command, err := trades(a)["OrderSend"](e.ctx)
			lostTrade(t, command, err)
			e.tradeFailure = codes.OK
		},
		"not used": func(*tradelocker.TradeLockerAccount) {},
		"and resumed": func(a *tradelocker.TradeLockerAccount) {
			_, err := a.ConnectByToken(e.ctx)
			ok(t, err)
			ok(t, reconnect(e, a))
		},
	} {
		e.mu.Lock()
		e.accounts[ownID] = "42"
		e.mu.Unlock()
		later, err := tradelocker.NewTradeLockerAccount(tradelocker.Options{APIKey: "key-1", ID: ownID, GRPCServer: "http://" + e.address})
		ok(t, err)
		use(later)
		if what != "not used" { // anything that was sent with it makes it count
			same(t, true, slices.Equal([]string{ownID}, later.ConnectionIDs()), what)
		}
		failed, err := later.DisconnectAll(e.ctx)
		ok(t, err)
		same(t, 0, len(failed), what)
		same(t, 0, len(e.accounts), what)
		e.forget()
		_, err = later.DisconnectAll(e.ctx)
		ok(t, err)
		same(t, 0, e.count("Disconnect"), "it is closed already")
		_ = later.Close()
	}
}

func reconnect(e *env, a *tradelocker.TradeLockerAccount) error {
	_, err := a.ConnectWithGrant(e.ctx, "42", "grant-1")
	return err
}

func TestAnIDThatWasDisconnectedCountsAgainWhenItIsOpenAgain(t *testing.T) {
	e := fixed(t)
	e.signIn()
	ok(t, e.account.Disconnect(e.ctx))
	same(t, 0, len(e.account.ConnectionIDs()))
	_, err := e.account.GetCapabilities(e.ctx) // says nothing about a connection
	ok(t, err)
	same(t, 0, len(e.account.ConnectionIDs()))
	e.mu.Lock()
	e.accounts[ownID] = "42" // another program connected it again
	e.mu.Unlock()
	_, err = e.account.AccountSummary(e.ctx)
	ok(t, err)
	same(t, 1, len(e.account.ConnectionIDs()))
	_, err = e.account.DisconnectAll(e.ctx)
	ok(t, err)
	same(t, 0, len(e.accounts))
}

func TestANamedConnectionThatIsOpenCounts(t *testing.T) {
	for what, use := range map[string]func(*env, context.Context) error{
		"checked":  func(e *env, ctx context.Context) error { _, err := e.account.ConnectByToken(ctx); return err },
		"repaired": func(e *env, ctx context.Context) error { _, err := e.account.Reconnect(ctx, false); return err },
	} {
		e := start(t) // an object without an id of its own
		e.mu.Lock()
		e.accounts[ownID] = "42"
		e.mu.Unlock()
		ok(t, use(e, e.account.OnConnection(e.ctx, ownID)))
		same(t, true, slices.Equal([]string{ownID}, e.account.ConnectionIDs()), what)
		_, err := e.account.DisconnectAll(e.ctx)
		ok(t, err)
		same(t, 0, len(e.accounts), what)
	}
}

func TestResumingTheSameAccountEndsNothing(t *testing.T) {
	e := fixed(t)
	e.signIn()
	later := startOn(t, listen(t), tradelocker.Options{APIKey: "key-1", ID: ownID}, "dns:///"+e.address)
	_, err := later.account.ConnectByToken(e.ctx)
	ok(t, err)
	before := later.account.OnConnection(e.ctx, ownID)
	ok(t, reconnect(e, later.account))
	_, err = trades(later.account)["OrderSend"](before)
	ok(t, err)
}

func TestDisconnectDoesNotOvertakeConnect(t *testing.T) {
	for _, key := range []string{"key-1", "TRIAL"} {
		for what, limit := range map[string]time.Duration{"cancelled": 0, "out of time": 100 * time.Millisecond} {
			t.Run(key+" "+what, func(t *testing.T) {
				listener := listen(t)
				e := startOn(t, listener, tradelocker.Options{APIKey: key}, "dns:///"+listener.Addr().String())
				e.connectLate = 500 * time.Millisecond
				ctx, cancel := context.WithCancel(e.ctx)
				if limit > 0 {
					ctx, cancel = context.WithTimeout(e.ctx, limit)
				} else {
					go func() {
						<-e.started
						cancel()
					}()
				}
				defer cancel()
				began := time.Now()
				_, err := e.account.ConnectWithGrant(ctx, "42", "grant-1")
				tried := refused(t, err).ConnectionID
				same(t, true, time.Since(began) < 400*time.Millisecond, "the caller does not wait")
				same(t, true, slices.Equal([]string{tried}, e.account.ConnectionIDs()))
				failed, err := e.account.DisconnectAll(ctx)
				ok(t, err)
				same(t, 0, len(failed)+len(e.account.ConnectionIDs()))
				same(t, "", e.account.ID(), "the caller was told that it is not connected")
				e.mu.Lock()
				defer e.mu.Unlock()
				same(t, 0, e.connectStopped, "cancelled on the wire")
				same(t, 0, e.overtaken, "a Disconnect came first")
				same(t, 0, len(e.accounts), "open and billed")
				same(t, 1, e.calls["Connect"])
				same(t, 1, e.calls["Disconnect"])
			})
		}
	}
}

func TestDisconnectWaitsForAConnectOfItsOwnID(t *testing.T) {
	e := fixed(t)
	e.connectLate = 400 * time.Millisecond
	ctx, cancel := context.WithCancel(e.ctx)
	go func() {
		<-e.started
		cancel()
	}()
	_, err := e.account.ConnectWithGrant(ctx, "42", "grant-1")
	same(t, "CANCELLED", refused(t, err).Code)
	ok(t, e.account.Disconnect(ctx))
	same(t, 0, e.overtaken+e.connectStopped+len(e.accounts)+len(e.account.ConnectionIDs()))
}

func TestAStoppedConnectThatIsRefusedLeavesNothing(t *testing.T) {
	e := start(t)
	e.connectLate = 300 * time.Millisecond
	e.connectErrors = []error{status.Error(codes.PermissionDenied, "INSUFFICIENT_FUNDS: no")}
	ctx, cancel := context.WithTimeout(e.ctx, 100*time.Millisecond)
	defer cancel()
	_, err := e.account.ConnectWithGrant(ctx, "42", "grant-1")
	refused(t, err)
	same(t, 1, len(e.account.ConnectionIDs()))
	_, err = e.account.DisconnectAll(ctx)
	ok(t, err)
	same(t, 0, len(e.account.ConnectionIDs())+e.count("Disconnect"))
}

func TestARepeatAfterAStoppedConnectIsTheSameConnection(t *testing.T) {
	e := start(t)
	e.connectLate = 300 * time.Millisecond
	ctx, cancel := context.WithTimeout(e.ctx, 100*time.Millisecond)
	defer cancel()
	_, err := e.account.ConnectWithGrant(ctx, "42", "grant-1")
	tried := refused(t, err).ConnectionID
	_, err = e.account.ConnectWithGrant(e.ctx, "42", "grant-1")
	ok(t, err)
	same(t, tried, e.account.ID())
	same(t, true, slices.Equal([]string{tried}, e.account.ConnectionIDs()))
}

func TestClosingTheObjectDoesNotCancelAConnect(t *testing.T) {
	e := start(t)
	e.connectLate = 300 * time.Millisecond
	go func() {
		<-e.started
		_ = e.account.Close()
	}()
	_, err := e.account.ConnectWithGrant(e.ctx, "42", "grant-1")
	same(t, true, errors.Is(err, tradelocker.ErrClosed))
	same(t, true, refused(t, err).ConnectionID != "")
	for until := time.Now().Add(20 * time.Second); time.Now().Before(until); time.Sleep(10 * time.Millisecond) {
		e.mu.Lock()
		over := e.connectBusy == 0 && (len(e.accounts) > 0 || e.connectStopped > 0)
		e.mu.Unlock()
		if over {
			break
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	same(t, 0, e.connectStopped)
	same(t, 1, len(e.accounts))
}

func TestNotFoundAfterAnUnclearConnectIsNotBelievedAtOnce(t *testing.T) {
	t.Run("it opens later", func(t *testing.T) {
		t.Parallel()
		e := start(t)
		e.openLater = 2 * time.Second
		_, err := e.account.ConnectWithGrant(e.ctx, "42", "grant-1")
		refused(t, err)
		failed, err := e.account.DisconnectAll(e.ctx)
		ok(t, err)
		same(t, 0, len(failed)+len(e.account.ConnectionIDs()))
		time.Sleep(500 * time.Millisecond)
		e.mu.Lock()
		defer e.mu.Unlock()
		same(t, 0, len(e.accounts), "open and billed")
	})
	t.Run("it never opens", func(t *testing.T) {
		t.Parallel()
		e := start(t)
		e.connectErrors = []error{status.Error(codes.Unavailable, "")}
		_, err := e.account.ConnectWithGrant(e.ctx, "42", "grant-1")
		refused(t, err)
		began := time.Now()
		done := make(chan error)
		go func() {
			_, err := e.account.DisconnectAll(e.ctx)
			done <- err
		}()
		time.Sleep(4 * time.Second)
		same(t, 1, len(e.account.ConnectionIDs()), "it may still open")
		ok(t, <-done)
		same(t, 0, len(e.account.ConnectionIDs()))
		same(t, true, time.Since(began) >= 5*time.Second && time.Since(began) < 8*time.Second)
	})
	t.Run("a clear one", func(t *testing.T) {
		t.Parallel()
		e := start(t)
		e.signIn()
		e.mu.Lock()
		clear(e.accounts) // closed elsewhere
		e.mu.Unlock()
		began := time.Now()
		_, err := e.account.DisconnectAll(e.ctx)
		ok(t, err)
		same(t, true, time.Since(began) < 2*time.Second, "here not found is certain")
	})
}

func TestDisconnectAllDoesNotWaitForOneAfterTheOther(t *testing.T) {
	e := start(t)
	e.signIn()
	for range 4 {
		_, err := e.account.Connect(e.ctx, "43")
		ok(t, err)
	}
	e.disconnectSlow = 500 * time.Millisecond
	began := time.Now()
	failed, err := e.account.DisconnectAll(e.ctx)
	ok(t, err)
	same(t, 0, len(failed)+len(e.accounts))
	same(t, true, time.Since(began) < 1500*time.Millisecond)
}

func TestABadConnectionIDIsRefusedAtOnce(t *testing.T) {
	e := start(t)
	bad := ownID + "\n"
	_, err := trades(e.account)["OrderSend"](e.account.OnConnection(e.ctx, bad))
	notSent(t, err)
	_, err = e.account.AccountSummary(e.account.OnConnection(e.ctx, bad))
	notSent(t, err)
	began := time.Now()
	_, err = e.service.ResolveOutcome(e.ctx, tradelocker.NewTradeOutcomeUnknown("OrderSend", "request-1", bad))
	notSent(t, err)
	_, err = e.service.WaitForResult(e.account.OnConnection(e.ctx, bad), &pb.Command{Operation: "OrderSend", ClientRequestId: "request-1"})
	notSent(t, err)
	same(t, true, time.Since(began) < 2*time.Second)
	same(t, 0, e.total())
}

func TestANilRequestIsRefused(t *testing.T) {
	e := start(t)
	_, history := e.account.History(e.ctx, nil)
	_, authenticate := e.account.Authenticate(e.ctx, nil)
	_, bars := e.account.Bars(e.ctx, nil)
	for _, err := range []error{history, authenticate, bars} {
		notSent(t, err)
	}
	same(t, 0, e.total())
}

func TestLoggersDoNotShowSecrets(t *testing.T) {
	var out bytes.Buffer
	options := tradelocker.Options{APIKey: "SECRET-key", ID: ownID}
	for _, handler := range []slog.Handler{slog.NewJSONHandler(&out, nil), slog.NewTextHandler(&out, nil)} {
		slog.New(handler).Info("start", "options", options, "pointer", &options,
			"account", start(t).account)
	}
	text, err := json.Marshal(map[string]any{"options": options})
	ok(t, err)
	out.Write(text)
	same(t, false, strings.Contains(out.String(), "SECRET") || strings.Contains(out.String(), ownID), out.String())
}

func TestARefusedConnectForgetsNothing(t *testing.T) {
	e := fixed(t) // an id of the caller that is open
	e.signIn()
	_, err := e.account.Connect(e.ctx, "43")
	same(t, "CONNECTION_ID_IN_USE", refused(t, err).Code)
	same(t, ownID, refused(t, err).ConnectionID)
	same(t, true, slices.Equal([]string{ownID}, e.account.ConnectionIDs()))

	e = start(t) // an id that may be open, and a repeat that is refused
	e.connectErrors = []error{status.Error(codes.Unavailable, ""), status.Error(codes.ResourceExhausted, "AUTHORITY_BUSY: wait"), status.Error(codes.PermissionDenied, "INSUFFICIENT_FUNDS: no")}
	for range 3 {
		_, err = e.account.ConnectWithGrant(e.ctx, "42", "grant-1")
		refused(t, err)
	}
	tried := refused(t, err).ConnectionID
	same(t, true, slices.Equal([]string{tried}, e.account.ConnectionIDs()))
	_, err = e.account.ConnectWithGrant(e.ctx, "42", "grant-1")
	ok(t, err)
	same(t, tried, e.account.ID(), "the same id again")

	e = start(t) // an id this call made
	e.connectErrors = []error{status.Error(codes.PermissionDenied, "INSUFFICIENT_FUNDS: no")}
	_, err = e.account.ConnectWithGrant(e.ctx, "42", "grant-1")
	same(t, true, refused(t, err).ConnectionID != "")
	same(t, 0, len(e.account.ConnectionIDs()))
}

func TestDisconnectAllTriesEveryConnection(t *testing.T) {
	e := start(t)
	e.signIn()
	one := e.account.ID()
	_, err := e.account.Connect(e.ctx, "43")
	ok(t, err)
	two := e.account.ID()
	e.mu.Lock()
	delete(e.accounts, one) // closed elsewhere
	e.mu.Unlock()
	failed, err := e.account.DisconnectAll(e.ctx)
	ok(t, err)
	same(t, 0, len(failed)+len(e.account.ConnectionIDs()))
	same(t, 0, len(e.accounts))

	_, err = e.account.Connect(e.ctx, "42")
	ok(t, err)
	_, err = e.account.Connect(e.ctx, "43")
	ok(t, err)
	e.disconnectFail = status.Error(codes.Unavailable, "")
	e.forget()
	failed, err = e.account.DisconnectAll(e.ctx)
	same(t, true, err != nil)
	same(t, 2, len(failed))
	same(t, 2, e.count("Disconnect"))
	same(t, true, slices.Equal(failed, e.account.ConnectionIDs()), "they may still be open")
	_ = two
}

func TestDisconnectWorksAfterTheCallerStopped(t *testing.T) {
	e := start(t)
	e.signIn()
	_, err := e.account.Connect(e.ctx, "43")
	ok(t, err)
	ctx, cancel := context.WithCancel(e.ctx)
	cancel()
	ok(t, e.account.Disconnect(ctx))
	failed, err := e.account.DisconnectAll(ctx)
	ok(t, err)
	same(t, 0, len(failed)+len(e.accounts))
}

func TestOptionsAndWaitsAreChecked(t *testing.T) {
	e := start(t)
	for _, limit := range []time.Duration{-1, 2 * time.Hour, math.MaxInt64, math.MinInt64} {
		_, err := tradelocker.NewTradeLockerAccount(tradelocker.Options{CallTimeout: limit})
		notSent(t, err)
	}
	command := &pb.Command{Operation: "OrderSend", ClientRequestId: "request-1"}
	for _, limit := range []time.Duration{0, -1, 25 * time.Hour, math.MaxInt64} {
		_, err := e.service.WaitForResultWithin(e.ctx, command, limit)
		notSent(t, err)
		same(t, "request-1", refused(t, err).ClientRequestID)
		_, err = e.service.ResolveOutcomeWithin(e.ctx, tradelocker.NewTradeOutcomeUnknown("OrderSend", "request-1", ""), limit)
		notSent(t, err)
	}
	same(t, 0, e.total())
}

func TestAReadWorksAgainAsSoonAsTheServiceIsBack(t *testing.T) {
	listener := listen(t)
	address := listener.Addr().String()
	e := startOn(t, listener, tradelocker.Options{}, "dns:///"+address)
	_, err := e.account.Symbols(e.ctx)
	ok(t, err)
	e.server.Stop()
	for range 6 { // a long time without the service
		_, err = e.account.Symbols(e.ctx)
		same(t, codes.Unavailable, refused(t, err).StatusCode)
	}
	again, err := net.Listen("tcp", address)
	ok(t, err)
	t.Cleanup(e.fake.serve(again).Stop)
	_, err = e.account.Symbols(e.ctx)
	ok(t, err)
}

func TestReadsAreRetriedTwiceAtMost(t *testing.T) {
	e := start(t)
	e.failReads = 2
	began := time.Now()
	reply, err := e.account.Symbols(e.ctx)
	ok(t, err)
	same(t, 8, len(reply.Instruments))
	same(t, 3, e.count("Symbols"))
	same(t, true, time.Since(began) >= 740*time.Millisecond, "backoff 0.25 s and 0.5 s")
	e.failReads = 5
	e.forget()
	_, err = e.account.Symbols(e.ctx)
	same(t, "SERVICE_STARTING", refused(t, err).Code)
	same(t, 3, e.count("Symbols"))
}

func TestAReadIsRetriedOnUnavailableOnly(t *testing.T) {
	for _, code := range []codes.Code{codes.Internal, codes.Unknown, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted} {
		e := start(t)
		e.failAll = code
		_, err := e.account.Symbols(e.ctx)
		same(t, code, refused(t, err).StatusCode)
		same(t, 1, e.count("Symbols"))
	}
}

func TestARefusalWithoutAReasonHasTheStatusName(t *testing.T) {
	e := startOn(t, listen(t), tradelocker.Options{}, "dns:///127.0.0.1:1")
	err := e.account.Disconnect(e.ctx)
	same(t, "UNAVAILABLE", refused(t, err).Code)
}

func TestAReasonWithoutATextIsStillTheCode(t *testing.T) {
	// The service answers a wrong sign-in with the reason alone.
	for detail, code := range map[string]string{"REAUTHENTICATION_REQUIRED": "REAUTHENTICATION_REQUIRED", "REASON: text": "REASON",
		"Command not found.": "FAILED_PRECONDITION", "A: b": "FAILED_PRECONDITION", "": "FAILED_PRECONDITION", "NOT A REASON": "FAILED_PRECONDITION"} {
		e := start(t)
		e.tradeFailure, e.tradeDetail = codes.FailedPrecondition, detail
		_, err := trades(e.account)["OrderSend"](e.ctx)
		same(t, code, refused(t, err).Code, detail)
		same(t, detail, refused(t, err).Message)
	}
}

func TestAReadOfACancelledCallerStops(t *testing.T) {
	e := start(t)
	e.failReads = 5
	ctx, cancel := context.WithTimeout(e.ctx, 100*time.Millisecond)
	defer cancel()
	_, err := e.account.Symbols(ctx)
	same(t, "DEADLINE_EXCEEDED", refused(t, err).Code)
	same(t, true, errors.Is(err, context.DeadlineExceeded))
	same(t, 1, e.count("Symbols"))
	cancelled, stop := context.WithCancel(e.ctx)
	stop()
	_, err = e.account.Symbols(cancelled)
	same(t, "CANCELLED", refused(t, err).Code)
	same(t, true, errors.Is(err, context.Canceled))
	same(t, 1, e.count("Symbols"))
}

func TestEveryReadReachesItsMethod(t *testing.T) {
	e := start(t)
	a := e.account
	_, err := a.ConnectByToken(e.ctx)
	same(t, "EMPTY_REPLY", refused(t, err).Code)
	e.signIn()
	connection, err := a.ConnectByToken(e.ctx)
	ok(t, err)
	same(t, e.account.ID(), connection.Data.Id)
	repaired, err := a.Reconnect(e.ctx, false)
	ok(t, err)
	same(t, false, repaired.Data.LinkWasRecreated)
	same(t, true, last[*pb.ReconnectRequest](e.fake, "Reconnect").ForceReconnection == nil, "the flag is sent only when asked")
	repaired, err = a.Reconnect(e.ctx, true)
	ok(t, err)
	same(t, true, repaired.Data.LinkWasRecreated)
	capabilities, err := a.GetCapabilities(e.ctx)
	ok(t, err)
	same(t, "fake", capabilities.Provider)
	deals, err := a.History(e.ctx, &pb.HistoryRequest{FromMs: 9007199254740993, ToMs: 9007199254740995})
	ok(t, err)
	same(t, "d1", deals.Deals[0].Id)
	same(t, int64(9007199254740993), last[*pb.HistoryRequest](e.fake, "History").FromMs, "64-bit integers keep every digit")
	journal, err := a.Journal(e.ctx)
	ok(t, err)
	same(t, "connection", journal.Entries[0].Kind)
	instrument, err := a.SymbolInfo(e.ctx, "7")
	ok(t, err)
	same(t, "7", instrument.Id)
	margin, err := a.RequiredMargin(e.ctx, &pb.RequiredMarginRequest{SymbolId: "7", Side: "buy", Quantity: &pb.DecimalValue{Value: "1"}})
	ok(t, err)
	same(t, "USD", margin.Currency)
	_, err = a.RequiredMargin(e.ctx, &pb.RequiredMarginRequest{SymbolId: "7", Quantity: &pb.DecimalValue{Value: "1e3"}})
	notSent(t, err)
	same(t, 1, e.count("RequiredMargin"))
	bars, err := a.Bars(e.ctx, &pb.BarsRequest{SymbolId: "7", Period: "M1"})
	ok(t, err)
	same(t, int64(1), bars.Bars[0].TimestampMs)
	ok(t, a.Disconnect(e.ctx))
	same(t, 1, e.count("Disconnect"))
}

func TestAMissingPriceIsEmptyAndSymbolsAreReadOnce(t *testing.T) {
	e := start(t)
	for _, name := range []string{"eurusd", "7"} {
		quote, err := e.service.Quote(e.ctx, name)
		ok(t, err)
		same(t, tradelocker.BidAsk{Bid: "1.10001"}, quote)
	}
	same(t, 1, e.count("Symbols"))
}

func TestPositionsCanBeFilteredBySymbol(t *testing.T) {
	e := start(t)
	all, err := e.service.Positions(e.ctx)
	ok(t, err)
	same(t, 3, len(all))
	some, err := e.service.PositionsOf(e.ctx, "EURUSD")
	ok(t, err)
	same(t, 1, len(some))
	same(t, "p1", some[0].Id)
	for _, unknown := range []string{"NOPE", ""} {
		_, err = e.service.PositionsOf(e.ctx, unknown)
		same(t, "SYMBOL_NOT_FOUND", refused(t, err).Code)
	}
}

func TestDecimalsAreExact(t *testing.T) {
	for _, text := range []string{"1000", "0.00001", "-5.10", "1234567890123456789012345678901.23"} {
		value, err := tradelocker.Dec(text)
		ok(t, err)
		same(t, text, value.Value)
	}
	for _, bad := range []string{"", " 1", "1 ", "1\n", "+1", "1e3", "1E3", "1,5", ".5", "5.", "NaN", "Infinity", "0x10", "--1", "١"} {
		_, err := tradelocker.Dec(bad)
		notSent(t, err)
	}
}

func TestAMissingValueIsEmptyNotZero(t *testing.T) {
	for _, value := range []*pb.DecimalValue{nil, {}, (&pb.AccountSummaryReply{}).GetEquity()} {
		text, err := tradelocker.Text(value)
		ok(t, err)
		same(t, "", text)
	}
	text, err := tradelocker.Text(&pb.DecimalValue{Value: "0"})
	ok(t, err)
	same(t, "0", text)
	for _, bad := range []string{"abc", "NaN"} {
		_, err := tradelocker.Text(&pb.DecimalValue{Value: bad})
		same(t, "BAD_DECIMAL", refused(t, err).Code)
	}
}
