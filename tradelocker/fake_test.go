package tradelocker_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/MetaRPC/GoTradeLocker/package"
	"github.com/MetaRPC/GoTradeLocker/tradelocker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

const (
	connectionID = "0f8fad5b-d9cb-469f-a165-70867728950e" // the service chooses it for a trial
	noRecord     = "Command not found."
)

var tradeNames = []string{"OrderSend", "OrderCancel", "OrderModify", "PositionClose", "PositionModify"}

// fake is the service the tests talk to. No test uses the network outside this computer.
type fake struct {
	pb.UnimplementedAuthenticationServer
	pb.UnimplementedConnectionServer
	pb.UnimplementedAccountHelperServer
	pb.UnimplementedMarketInfoServer
	pb.UnimplementedTradingHelperServer
	pb.UnimplementedQuoteHistoryServer
	pb.UnimplementedSubscriptionServiceServer
	pb.UnimplementedCapabilitiesServer

	mu       sync.Mutex
	calls    map[string]int
	requests map[string]proto.Message
	metadata map[string]metadata.MD

	// How the service should answer.
	accounts       map[string]string // connection id -> account id
	commands       map[string]string // request id -> connection id
	connectFails   codes.Code
	states         []pb.CommandState // answers of GetCommand, one after another; the last one stays
	pollFailures   []error           // the first answers of GetCommand
	positions      []*pb.Position    // instead of the usual ones, when not nil
	afterOrder     []*pb.Position    // the positions after the next OrderSend, when not nil
	commandOrder   *pb.Order
	noSymbols      int // the first answers of Symbols are empty
	slowSymbols    time.Duration
	streamFailures []error // the first ends of OnQuotes
	quoteFailure   error
	manyQuotes     uint64 // OnQuotes sends this many of every symbol at once
	endlessQuotes  bool   // OnQuotes sends all symbols every 5 ms
	lostOrders     bool   // OrderSend is executed, but its answer is lost
	disconnectFail error
	disconnectSlow time.Duration
	modifyDelay    time.Duration
	closeDelay     time.Duration
	atServer       func(method string) // called when a trade has reached the service
	closeWaits     time.Duration       // a close waits behind another trade; it is refused when its connection is gone by then
	slowPositions  time.Duration
	connectSlow    time.Duration
	connectLate    time.Duration // Connect opens nothing before this time
	openLater      time.Duration // Connect answers at once; the connection opens after this time
	connectBusy    int           // Connects the service is working on
	connectStopped int           // Connects that were cancelled on the wire
	overtaken      int           // Disconnects that came while a Connect was on its way
	connectErrors  []error       // the first answers of Connect
	silentStreams  int           // the first OnQuotes streams send nothing
	lastClose      func(n int) (*pb.Command, error)
	failReads      int
	failAll        codes.Code
	failStreams    int
	endStreams     int
	rejectCloses   bool
	tradeFailure   codes.Code
	tradeDetail    string
	tradeDelay     time.Duration
	tradeEmpty     bool
	tradeState     pb.CommandState
	commandState   pb.CommandState
	commandMissing int
	commandRefused error

	started chan struct{} // one entry for every trade that reached the service
	ended   chan struct{} // one entry for every OnAccount stream that ended
}

func (f *fake) saw(method string, request any, ctx context.Context) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls[method]++
	f.metadata[method], _ = metadata.FromIncomingContext(ctx)
	if message, ok := request.(proto.Message); ok {
		f.requests[method] = message
	}
}

func (f *fake) count(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[method]
}

func (f *fake) total() (sum int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, n := range f.calls {
		sum += n
	}
	return sum
}

func (f *fake) forget() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = map[string]int{}
}

// header is the value of one header of the last call, or "" without it.
func (f *fake) header(method, name string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return strings.Join(f.metadata[method].Get(name), ",")
}

// last is the last request of a method.
func last[T proto.Message](f *fake, method string) T {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests[method].(T)
}

func isTrade(method string) bool {
	for _, name := range tradeNames {
		if name == method {
			return true
		}
	}
	return false
}

func (f *fake) unary(ctx context.Context, request any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	method := info.FullMethod[strings.LastIndex(info.FullMethod, "/")+1:]
	f.saw(method, request, ctx)
	if f.failAll != codes.OK {
		return nil, status.Error(f.failAll, "SERVICE_STARTING: wait")
	}
	if !isTrade(method) {
		f.mu.Lock()
		fail := method == "Symbols" && f.failReads > 0
		if fail {
			f.failReads--
		}
		f.mu.Unlock()
		if fail {
			return nil, status.Error(codes.Unavailable, "SERVICE_STARTING: wait")
		}
		return next(ctx, request)
	}
	f.mu.Lock()
	f.commands[request.(interface{ GetClientRequestId() string }).GetClientRequestId()] = strings.Join(f.metadata[method].Get("id"), "")
	if method == "OrderSend" && f.afterOrder != nil {
		f.positions = f.afterOrder
	}
	f.mu.Unlock()
	f.started <- struct{}{}
	if f.atServer != nil {
		f.atServer(method)
	}
	delay := f.tradeDelay
	if method == "PositionModify" {
		delay += f.modifyDelay
	} else if method == "PositionClose" {
		delay += f.closeDelay
	}
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	if method == "OrderSend" && f.lostOrders {
		return nil, status.Error(codes.Unavailable, "")
	}
	if f.tradeFailure != codes.OK {
		return nil, status.Error(f.tradeFailure, f.tradeDetail)
	}
	if f.tradeEmpty {
		return &pb.Command{}, nil
	}
	id := request.(interface{ GetClientRequestId() string }).GetClientRequestId()
	if method == "PositionClose" && f.closeWaits > 0 {
		time.Sleep(f.closeWaits) // the service goes on, also when the caller stopped waiting
		f.mu.Lock()
		_, open := f.accounts[strings.Join(f.metadata[method].Get("id"), "")]
		f.mu.Unlock()
		if !open {
			return nil, status.Error(codes.NotFound, "Connection was disconnected before dispatch.")
		}
	}
	if method == "PositionClose" && f.lastClose != nil {
		if command, err := f.lastClose(f.count(method)); command != nil || err != nil {
			return command, err
		}
	}
	if method == "PositionClose" && f.rejectCloses {
		return &pb.Command{ClientRequestId: id, Operation: method, State: pb.CommandState_REJECTED, ErrorCode: "NOT_ENOUGH_MONEY"}, nil
	}
	return &pb.Command{ClientRequestId: id, Operation: method, State: f.tradeState, PositionId: "p9"}, nil
}

func (f *fake) Authenticate(context.Context, *pb.AuthenticationRequest) (*pb.AuthenticationReply, error) {
	return &pb.AuthenticationReply{GrantId: "grant-1", Accounts: []*pb.ProviderAccount{{AccountId: "42", AccountNumber: "1001", Currency: "USD"}}}, nil
}

func (f *fake) Connect(ctx context.Context, r *pb.ConnectRequest) (*pb.ConnectionReply, error) {
	if r.GrantId != "grant-1" {
		return nil, status.Error(codes.NotFound, "GRANT_NOT_FOUND: sign in again")
	}
	if r.AccountId == "empty" {
		return &pb.ConnectionReply{}, nil
	}
	if f.connectLate > 0 {
		f.mu.Lock()
		f.connectBusy++
		f.mu.Unlock()
		f.started <- struct{}{}
		time.Sleep(f.connectLate)
		f.mu.Lock()
		f.connectBusy--
		if ctx.Err() != nil {
			f.connectStopped++
		}
		f.mu.Unlock()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	md, _ := metadata.FromIncomingContext(ctx)
	if f.openLater > 0 {
		id := strings.Join(md.Get("id"), "")
		time.AfterFunc(f.openLater, func() {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.accounts[id] = r.AccountId
		})
		return nil, status.Error(codes.Unavailable, "")
	}
	defer func() { // the account is moved at once, the answer comes later
		if f.connectSlow > 0 {
			f.mu.Unlock()
			f.started <- struct{}{}
			time.Sleep(f.connectSlow)
			f.mu.Lock()
		}
	}()
	id := strings.Join(md.Get("id"), "")
	if id == "" || strings.Join(md.Get("apikey"), "") == "TRIAL" {
		id = connectionID
	}
	if len(f.connectErrors) > 0 {
		failure := f.connectErrors[0]
		f.connectErrors = f.connectErrors[1:]
		return nil, failure
	}
	if open, known := f.accounts[id]; known && open != r.AccountId {
		return nil, status.Error(codes.AlreadyExists, "CONNECTION_ID_IN_USE: another account")
	}
	f.accounts[id] = r.AccountId
	if f.connectFails != codes.OK {
		return nil, status.Error(f.connectFails, "")
	}
	return &pb.ConnectionReply{Data: &pb.ConnectionData{Id: id, AccountId: r.AccountId, Environment: "demo", CreatedMs: 9007199254740993}}, nil
}

func (f *fake) ConnectByToken(ctx context.Context, _ *pb.Empty) (*pb.ConnectionReply, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	if len(md.Get("id")) == 0 {
		return &pb.ConnectionReply{}, nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return &pb.ConnectionReply{Data: &pb.ConnectionData{Id: md.Get("id")[0], AccountId: f.accounts[md.Get("id")[0]]}}, nil
}

func (f *fake) Reconnect(_ context.Context, r *pb.ReconnectRequest) (*pb.ReconnectReply, error) {
	return &pb.ReconnectReply{Data: &pb.ReconnectData{Id: connectionID, LinkWasRecreated: r.GetForceReconnection()}}, nil
}

func (f *fake) Disconnect(ctx context.Context, _ *pb.Empty) (*pb.Empty, error) {
	time.Sleep(f.disconnectSlow)
	f.mu.Lock()
	defer f.mu.Unlock()
	md, _ := metadata.FromIncomingContext(ctx)
	id := strings.Join(md.Get("id"), "")
	if f.connectBusy > 0 {
		f.overtaken++
	}
	if f.disconnectFail != nil {
		return nil, f.disconnectFail
	}
	if _, open := f.accounts[id]; !open {
		return nil, status.Error(codes.NotFound, "TERMINAL_INSTANCE_NOT_FOUND: not open")
	}
	delete(f.accounts, id)
	return &pb.Empty{}, nil
}

func (f *fake) AccountSummary(context.Context, *pb.Empty) (*pb.AccountSummaryReply, error) {
	return &pb.AccountSummaryReply{Currency: "USD", Balance: &pb.DecimalValue{Value: "10000.12345678"}}, nil
}

func (f *fake) OpenedOrders(context.Context, *pb.Empty) (*pb.Snapshot, error) {
	if f.slowPositions > 0 {
		f.started <- struct{}{}
		time.Sleep(f.slowPositions)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.positions != nil {
		return &pb.Snapshot{Positions: f.positions}, nil
	}
	return &pb.Snapshot{Positions: []*pb.Position{{Id: "p1", SymbolId: "7", Quantity: &pb.DecimalValue{Value: "1000.50"}}, {Id: "p2", SymbolId: "8", Quantity: &pb.DecimalValue{Value: "2"}},
		{Id: "p9", SymbolId: "9", Quantity: &pb.DecimalValue{Value: "0.00000001"}}}}, nil
}

func (f *fake) History(context.Context, *pb.HistoryRequest) (*pb.HistoryReply, error) {
	return &pb.HistoryReply{Deals: []*pb.Deal{{Id: "d1"}}}, nil
}

func (f *fake) Journal(context.Context, *pb.Empty) (*pb.JournalReply, error) {
	return &pb.JournalReply{Entries: []*pb.JournalEntry{{Kind: "connection"}}}, nil
}

func (f *fake) Symbols(ctx context.Context, _ *pb.Empty) (*pb.InstrumentsReply, error) {
	if f.slowSymbols > 0 {
		f.started <- struct{}{}
		time.Sleep(f.slowSymbols)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.noSymbols > 0 {
		f.noSymbols--
		return &pb.InstrumentsReply{}, nil
	}
	md, _ := metadata.FromIncomingContext(ctx)
	if f.accounts[strings.Join(md.Get("id"), "")] == "43" { // the other account numbers its symbols differently
		return &pb.InstrumentsReply{Instruments: []*pb.Instrument{{Id: "99", Name: "EURUSD"}, {Id: "7", Name: "XAUUSD"}}}, nil
	}
	return &pb.InstrumentsReply{Instruments: []*pb.Instrument{{Id: "7", Name: "EURUSD", Digits: 5, MinQuantity: &pb.DecimalValue{Value: "1000"}},
		{Id: "20", Name: "Dup"}, {Id: "21", Name: "DUP"}, {Id: "22", Name: "Twice"}, {Id: "23", Name: "Twice"}, {Id: "24", Name: "25"}, {Id: "25", Name: "Other"},
		{Id: "aB", Name: "Id"}}}, nil
}

func (f *fake) SymbolInfo(_ context.Context, r *pb.SymbolRequest) (*pb.Instrument, error) {
	return &pb.Instrument{Id: r.SymbolId}, nil
}

func (f *fake) Quote(_ context.Context, r *pb.SymbolRequest) (*pb.Quote, error) {
	if f.quoteFailure != nil {
		return nil, f.quoteFailure
	}
	return &pb.Quote{SymbolId: r.SymbolId, Bid: &pb.DecimalValue{Value: "1.10001"}}, nil
}

func (f *fake) RequiredMargin(context.Context, *pb.RequiredMarginRequest) (*pb.RequiredMarginReply, error) {
	return &pb.RequiredMarginReply{Currency: "USD", Margin: &pb.DecimalValue{Value: "33.30"}}, nil
}

func (f *fake) Bars(context.Context, *pb.BarsRequest) (*pb.BarsReply, error) {
	return &pb.BarsReply{Bars: []*pb.Bar{{TimestampMs: 1}}}, nil
}

func (f *fake) GetCapabilities(context.Context, *pb.Empty) (*pb.CapabilitiesReply, error) {
	return &pb.CapabilitiesReply{Provider: "fake"}, nil
}

func (f *fake) GetCommand(_ context.Context, r *pb.GetCommandRequest) (*pb.Command, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.commandRefused != nil {
		return nil, f.commandRefused
	}
	if len(f.pollFailures) > 0 {
		failure := f.pollFailures[0]
		f.pollFailures = f.pollFailures[1:]
		return nil, failure
	}
	asked := strings.Join(f.metadata["GetCommand"].Get("id"), "")
	if on, known := f.commands[r.ClientRequestId]; known && on != asked { // a command is known only where it was sent
		return nil, status.Error(codes.NotFound, noRecord)
	}
	if f.commandMissing > 0 {
		f.commandMissing--
		return nil, status.Error(codes.NotFound, noRecord)
	}
	state := f.commandState
	if len(f.states) > 0 {
		if state = f.states[0]; len(f.states) > 1 {
			f.states = f.states[1:]
		}
	}
	command := &pb.Command{ClientRequestId: r.ClientRequestId, Operation: r.Operation, State: state, OrderId: "o9", ConfirmedOrder: f.commandOrder}
	if state == pb.CommandState_COMPLETED {
		command.PositionId = "p9"
	}
	return command, nil
}

func (f *fake) OnQuotes(r *pb.SubscribeRequest, stream grpc.ServerStreamingServer[pb.StreamEvent]) error {
	f.saw("OnQuotes", r, stream.Context())
	f.mu.Lock()
	silent := f.silentStreams > 0
	f.silentStreams--
	var failure error
	if len(f.streamFailures) > 0 {
		failure = f.streamFailures[0]
		f.streamFailures = f.streamFailures[1:]
	}
	f.mu.Unlock()
	if silent {
		<-stream.Context().Done()
		return nil
	}
	if failure != nil {
		return failure
	}
	for sequence := uint64(1); sequence <= f.manyQuotes; sequence++ {
		for _, symbol := range r.SymbolIds {
			_ = stream.Send(&pb.StreamEvent{Sequence: sequence, Kind: "quote", Quote: &pb.Quote{SymbolId: symbol}})
		}
	}
	for sequence := uint64(1); f.endlessQuotes; sequence++ {
		for _, symbol := range r.SymbolIds {
			if err := stream.Send(&pb.StreamEvent{Sequence: sequence, Kind: "quote", Quote: &pb.Quote{SymbolId: symbol}}); err != nil {
				return err
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	if f.manyQuotes > 0 {
		<-stream.Context().Done()
		return nil
	}
	_ = stream.Send(&pb.StreamEvent{Sequence: 1, Kind: "quote", Quote: &pb.Quote{SymbolId: r.SymbolIds[0], Bid: &pb.DecimalValue{Value: "1.10001"}}})
	f.mu.Lock()
	fail, end := f.failStreams > 0, f.endStreams > 0
	if fail {
		f.failStreams--
	} else if end {
		f.endStreams--
	}
	f.mu.Unlock()
	if fail {
		return status.Error(codes.Unavailable, "SERVICE_STARTING: wait")
	}
	if !end {
		<-stream.Context().Done()
		return status.FromContextError(stream.Context().Err()).Err()
	}
	return nil
}

func (f *fake) OnTrade(r *pb.Empty, stream grpc.ServerStreamingServer[pb.StreamEvent]) error {
	f.saw("OnTrade", r, stream.Context())
	return status.Error(codes.PermissionDenied, "INSUFFICIENT_FUNDS: top up")
}

func (f *fake) OnAccount(r *pb.Empty, stream grpc.ServerStreamingServer[pb.StreamEvent]) error {
	f.saw("OnAccount", r, stream.Context())
	defer func() { f.ended <- struct{}{} }()
	for sequence := uint64(1); ; sequence++ {
		if err := stream.Send(&pb.StreamEvent{Sequence: sequence, Kind: "account"}); err != nil {
			return err
		}
		select {
		case <-stream.Context().Done():
			return status.FromContextError(stream.Context().Err()).Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// env is one test: a fake service and the three layers on top of it.
type env struct {
	*fake
	t       *testing.T
	ctx     context.Context
	server  *grpc.Server
	address string
	account *tradelocker.TradeLockerAccount
	service *tradelocker.TradeLockerService
	sugar   *tradelocker.TradeLockerSugar
}

// start runs the fake in memory.
func start(t *testing.T) *env {
	listener := bufconn.Listen(1 << 20)
	return startOn(t, listener, tradelocker.Options{APIKey: "key-1"}, "passthrough:///fake",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
}

// startOnSocket runs the fake on a real socket of this computer.
func startOnSocket(t *testing.T, dial ...grpc.DialOption) *env {
	listener := listen(t)
	return startOn(t, listener, tradelocker.Options{APIKey: "key-1"}, "dns:///"+listener.Addr().String(), dial...)
}

func startOn(t *testing.T, listener net.Listener, options tradelocker.Options, target string, dial ...grpc.DialOption) *env {
	t.Helper()
	f := &fake{calls: map[string]int{}, requests: map[string]proto.Message{}, metadata: map[string]metadata.MD{},
		accounts: map[string]string{}, commands: map[string]string{},
		tradeState: pb.CommandState_SUBMITTED, commandState: pb.CommandState_COMPLETED,
		started: make(chan struct{}, 1000), ended: make(chan struct{}, 1000)}
	server := f.serve(listener)
	account, err := tradelocker.NewForTest(options, target, append(dial, grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(func() {
		cancel()
		_ = account.Close()
		server.Stop()
	})
	service := tradelocker.NewTradeLockerService(account)
	return &env{fake: f, t: t, ctx: ctx, server: server, address: listener.Addr().String(), account: account, service: service, sugar: tradelocker.NewTradeLockerSugar(service)}
}

func (f *fake) serve(listener net.Listener) *grpc.Server {
	server := grpc.NewServer(grpc.UnaryInterceptor(f.unary))
	pb.RegisterAuthenticationServer(server, f)
	pb.RegisterConnectionServer(server, f)
	pb.RegisterAccountHelperServer(server, f)
	pb.RegisterMarketInfoServer(server, f)
	pb.RegisterTradingHelperServer(server, f)
	pb.RegisterQuoteHistoryServer(server, f)
	pb.RegisterSubscriptionServiceServer(server, f)
	pb.RegisterCapabilitiesServer(server, f)
	go func() { _ = server.Serve(listener) }()
	return server
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	return listener
}

func (e *env) signIn() {
	e.t.Helper()
	_, err := e.account.AuthenticateWithPassword(e.ctx, "a@example.com", "secret", "DEMO")
	ok(e.t, err)
	_, err = e.account.Connect(e.ctx, e.account.Accounts()[0].AccountId)
	ok(e.t, err)
}

// trades are the five trading calls.
func trades(a *tradelocker.TradeLockerAccount) map[string]func(context.Context) (*pb.Command, error) {
	one := &pb.DecimalValue{Value: "1"}
	return map[string]func(context.Context) (*pb.Command, error){
		"OrderSend": func(ctx context.Context) (*pb.Command, error) {
			return a.OrderSend(ctx, &pb.PlaceOrderRequest{SymbolId: "7", Side: "buy", Type: "market", Quantity: one})
		},
		"OrderCancel": func(ctx context.Context) (*pb.Command, error) {
			return a.OrderCancel(ctx, &pb.CancelOrderRequest{OrderId: "o1"})
		},
		"OrderModify": func(ctx context.Context) (*pb.Command, error) {
			return a.OrderModify(ctx, &pb.ModifyOrderRequest{OrderId: "o1", Price: one})
		},
		"PositionClose": func(ctx context.Context) (*pb.Command, error) {
			return a.PositionClose(ctx, &pb.ClosePositionRequest{PositionId: "p1", Quantity: one})
		},
		"PositionModify": func(ctx context.Context) (*pb.Command, error) {
			return a.PositionModify(ctx, &pb.ModifyPositionRequest{PositionId: "p1", StopLoss: &pb.ProtectionChange{Change: &pb.ProtectionChange_Value{Value: one}}})
		},
	}
}

func ok(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func same[T comparable](t *testing.T, want, got T, what ...string) {
	t.Helper()
	if want != got {
		t.Fatalf("%s: want %v, got %v", strings.Join(what, " "), want, got)
	}
}

// refused is the APIError of a call that must fail in an ordinary way.
func refused(t *testing.T, err error) *tradelocker.APIError {
	t.Helper()
	var lost *tradelocker.TradeOutcomeUnknownError
	var found *tradelocker.APIError
	if errors.As(err, &lost) || !errors.As(err, &found) {
		t.Fatalf("want an ordinary APIError, got %T %v", err, err)
	}
	return found
}

// lostTrade is the error of a trade that lost its answer.
func lostTrade(t *testing.T, command *pb.Command, err error) *tradelocker.TradeOutcomeUnknownError {
	t.Helper()
	var lost *tradelocker.TradeOutcomeUnknownError
	if command != nil || !errors.As(err, &lost) {
		t.Fatalf("want TradeOutcomeUnknownError, got %v and %T %v", command, err, err)
	}
	var asAPIError *tradelocker.APIError
	if !errors.As(err, &asAPIError) || asAPIError.Code != tradelocker.OutcomeUnknown {
		t.Fatalf("the lost trade is not an APIError with its code: %v", asAPIError)
	}
	return lost
}

func notSent(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, tradelocker.ErrInvalidArgument) {
		t.Fatalf("want ErrInvalidArgument, got %v", err)
	}
}

// quotes reads events of OnQuotes until it has the given number.
func (e *env) quotes(number int, onReconnect ...func(tradelocker.Reconnect)) (events []*pb.StreamEvent) {
	e.t.Helper()
	for event, err := range e.account.OnQuotes(e.ctx, []string{"7"}, onReconnect...) {
		ok(e.t, err)
		if events = append(events, event); len(events) == number {
			return events
		}
	}
	e.t.Fatal("the stream ended by itself")
	return nil
}

// seen waits for one entry of a channel of the fake.
func seen(t *testing.T, channel chan struct{}) {
	t.Helper()
	select {
	case <-channel:
	case <-time.After(5 * time.Second):
		t.Fatal("it did not happen")
	}
}
