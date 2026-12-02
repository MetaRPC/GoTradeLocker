package tradelocker

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	pb "github.com/MetaRPC/GoTradeLocker/package"
	"google.golang.org/grpc/codes"
)

// BidAsk holds two prices. "" means "not available".
type BidAsk struct {
	Bid, Ask string
}

// OrderParams describe an order. Empty Price, StopLoss, TakeProfit and ClientRequestID mean "not given".
type OrderParams struct {
	Symbol          string // name (for example EURUSD) or id
	Side            string // buy or sell
	Type            string // market, limit or stop
	Quantity        string // UNITS, not lots
	Price           string // limit and stop orders only
	StopLoss        string
	TakeProfit      string
	ClientRequestID string // made by the SDK when empty
}

// TradeLockerService offers plain values on top of TradeLockerAccount.
type TradeLockerService struct {
	account *TradeLockerAccount
	mu      sync.Mutex
	symbols map[string]*symbolTable // per connection: symbol ids differ from account to account
}

// String hides the connection ids.
func (s *TradeLockerService) String() string { return "TradeLockerService(" + s.account.server + ")" }

// GoString is String, for %#v.
func (s *TradeLockerService) GoString() string { return s.String() }

// symbolTable is the symbol list of one connection.
type symbolTable struct {
	list   int                         // listOf the connection when it was read; another number makes it useless
	exact  map[string][]*pb.Instrument // by name
	folded map[string][]*pb.Instrument // by name in lower case
	byID   map[string]*pb.Instrument
}

func newSymbolTable(instruments []*pb.Instrument) *symbolTable {
	table := &symbolTable{exact: map[string][]*pb.Instrument{}, folded: map[string][]*pb.Instrument{}, byID: map[string]*pb.Instrument{}}
	for _, instrument := range instruments {
		name := instrument.GetName()
		table.exact[name] = append(table.exact[name], instrument)
		table.folded[strings.ToLower(name)] = append(table.folded[strings.ToLower(name)], instrument)
		table.byID[instrument.GetId()] = instrument
	}
	return table
}

// find gives nil, nil when there is no such symbol.
func (t *symbolTable) find(nameOrID string) (*pb.Instrument, error) {
	for _, found := range [][]*pb.Instrument{t.exact[nameOrID], t.folded[strings.ToLower(nameOrID)]} {
		switch len(found) {
		case 0:
		case 1:
			return found[0], nil
		default:
			return nil, &APIError{Code: "SYMBOL_AMBIGUOUS", StatusCode: codes.FailedPrecondition, Message: "SYMBOL_AMBIGUOUS: several symbols are called " + nameOrID + "; use the exact name or the id"}
		}
	}
	return t.byID[nameOrID], nil
}

// NewTradeLockerService makes the middle layer.
func NewTradeLockerService(account *TradeLockerAccount) *TradeLockerService {
	return &TradeLockerService{account: account, symbols: map[string]*symbolTable{}}
}

// Account is the layer below.
func (s *TradeLockerService) Account() *TradeLockerAccount { return s.account }

// Balance is the account balance, or "" when not available.
func (s *TradeLockerService) Balance(ctx context.Context) (string, error) {
	summary, err := s.account.AccountSummary(ctx)
	if err != nil {
		return "", err
	}
	return Text(summary.GetBalance())
}

// Equity is the account equity, or "" when not available.
func (s *TradeLockerService) Equity(ctx context.Context) (string, error) {
	summary, err := s.account.AccountSummary(ctx)
	if err != nil {
		return "", err
	}
	return Text(summary.GetEquity())
}

// Symbol finds an instrument by its exact name, else by its name in any case, else by its id. When several symbols differ only in
// upper and lower case the error has the code SYMBOL_AMBIGUOUS. The list is read once per connection and read again on a miss.
func (s *TradeLockerService) Symbol(ctx context.Context, nameOrID string) (*pb.Instrument, error) {
	ctx = s.account.pin(ctx)
	if err := s.account.ready(ctx); err != nil {
		return nil, err // also when the list is known: it may be another account's by now
	}
	connection := s.account.connectionOf(ctx)
	s.mu.Lock()
	list, table := s.account.listOf(connection), s.symbols[connection]
	s.mu.Unlock()
	if table != nil && table.list != list {
		table = nil
	}
	for fresh := false; nameOrID != "" && !fresh; {
		if table == nil {
			reply, err := s.account.Symbols(ctx)
			if err != nil {
				return nil, err
			}
			table, fresh = newSymbolTable(reply.GetInstruments()), true
			table.list = list
			if len(reply.GetInstruments()) > 0 {
				s.mu.Lock()
				s.symbols[connection] = table
				s.mu.Unlock()
			}
		}
		instrument, err := table.find(nameOrID)
		if err != nil || instrument != nil {
			return instrument, err
		}
		table = nil // a miss: read the list once more
	}
	return nil, &APIError{Code: "SYMBOL_NOT_FOUND", StatusCode: codes.NotFound, Message: "SYMBOL_NOT_FOUND: " + nameOrID}
}

// Quote is the bid and ask of a symbol.
func (s *TradeLockerService) Quote(ctx context.Context, symbol string) (BidAsk, error) {
	ctx = s.account.pin(ctx)
	instrument, err := s.Symbol(ctx, symbol)
	if err != nil {
		return BidAsk{}, err
	}
	quote, err := s.account.Quote(ctx, instrument.GetId())
	if err != nil {
		return BidAsk{}, err
	}
	bid, err := Text(quote.GetBid())
	if err != nil {
		return BidAsk{}, err
	}
	ask, err := Text(quote.GetAsk())
	if err != nil {
		return BidAsk{}, err
	}
	return BidAsk{Bid: bid, Ask: ask}, nil
}

// Positions are all open positions.
func (s *TradeLockerService) Positions(ctx context.Context) ([]*pb.Position, error) {
	snapshot, err := s.account.OpenedOrders(ctx)
	if err != nil {
		return nil, err
	}
	return snapshot.GetPositions(), nil
}

// PositionsOf are the open positions of one symbol.
func (s *TradeLockerService) PositionsOf(ctx context.Context, symbol string) ([]*pb.Position, error) {
	ctx = s.account.pin(ctx)
	instrument, err := s.Symbol(ctx, symbol)
	if err != nil {
		return nil, err
	}
	all, err := s.Positions(ctx)
	if err != nil {
		return nil, err
	}
	var found []*pb.Position
	for _, position := range all {
		if position.GetSymbolId() == instrument.GetId() {
			found = append(found, position)
		}
	}
	return found, nil
}

// Order places an order. Sent exactly once. An order the broker refused comes back as a command in the state REJECTED, not as an error.
//
// The answer is often SUBMITTED, which only says that the broker got the order: see WaitForResult. COMPLETED means that the order was
// processed, not that all of it was filled: look at the position.
func (s *TradeLockerService) Order(ctx context.Context, order OrderParams) (*pb.Command, error) {
	if order.ClientRequestID == "" {
		order.ClientRequestID = newRequestID()
	}
	ctx = s.account.pin(ctx)
	command, err := s.order(ctx, order)
	return command, ofTrade(err, order.ClientRequestID, s.account.connectionOf(ctx))
}

func (s *TradeLockerService) order(ctx context.Context, order OrderParams) (*pb.Command, error) {
	if order.Side != "buy" && order.Side != "sell" {
		return nil, invalid("side must be buy or sell")
	}
	if order.Type != "market" && order.Type != "limit" && order.Type != "stop" {
		return nil, invalid("type must be market, limit or stop")
	}
	if order.Type == "market" && order.Price != "" {
		return nil, invalid("a market order has no price")
	}
	if order.Type != "market" && order.Price == "" {
		return nil, invalid("price is required for limit and stop orders")
	}
	quantity, err := Dec(order.Quantity)
	if err != nil {
		return nil, err
	}
	if !positive(order.Quantity) {
		return nil, invalid("quantity must be more than zero")
	}
	request := &pb.PlaceOrderRequest{ClientRequestId: order.ClientRequestID, Side: order.Side, Type: order.Type, Quantity: quantity}
	if order.Symbol == "" {
		return nil, invalid("the symbol is empty")
	}
	if !requestIDPattern.MatchString(order.ClientRequestID) {
		return nil, invalid("the client request id must be 8 to 100 characters of A-Z a-z 0-9 _ -")
	}
	for _, optional := range []struct {
		text   string
		target **pb.DecimalValue
	}{{order.Price, &request.Price}, {order.StopLoss, &request.StopLoss}, {order.TakeProfit, &request.TakeProfit}} {
		if optional.text != "" {
			if *optional.target, err = Dec(optional.text); err != nil {
				return nil, err
			}
			if !positive(optional.text) {
				return nil, invalid("price, stop loss and take profit must be more than zero")
			}
		}
	}
	instrument, err := s.Symbol(ctx, order.Symbol)
	if err != nil {
		return nil, err
	}
	request.SymbolId = instrument.GetId()
	return s.account.OrderSend(ctx, request)
}

const (
	defaultWait  = 45 * time.Second
	noRecordWait = 5 * time.Second
)

// WaitForResult waits until a command has its final state, for at most 45 seconds. See WaitForResultWithin.
func (s *TradeLockerService) WaitForResult(ctx context.Context, command *pb.Command) (*pb.Command, error) {
	return s.WaitForResultWithin(ctx, command, defaultWait)
}

// WaitForResultWithin asks GetCommand until the state is COMPLETED, REJECTED or EXPIRED_BEFORE_DISPATCH. It asks on the connection the
// trade was sent on, and goes on when the service is briefly unavailable. It only reads; it never sends a trade.
//
// When the time is over it returns the last state it saw, which can be SUBMITTED or EXECUTION_UNKNOWN: that is neither success nor
// failure, so check the positions and orders. A limit or stop order stays SUBMITTED while it waits at the broker, so for one the wait
// ends as soon as its order id is known.
// An error comes together with the last state. When the same request id was used on several connections and the command is a copy, the
// error has the code AMBIGUOUS_REQUEST_ID: say which connection with OnConnection.
func (s *TradeLockerService) WaitForResultWithin(ctx context.Context, command *pb.Command, timeout time.Duration) (*pb.Command, error) {
	if command.GetOperation() == "" || command.GetClientRequestId() == "" {
		return command, invalid("the command has no operation or no request id")
	}
	if err := checkWait(timeout); err != nil {
		return command, ofTrade(err, command.GetClientRequestId(), "")
	}
	if final(command) {
		return command, nil
	}
	connection, resting, err := s.account.whereSent(ctx, tradeName{command.GetOperation(), command.GetClientRequestId()}, command, "")
	if err != nil {
		return command, err
	}
	last, err := s.poll(s.account.on(ctx, connection), command, resting, timeout)
	return last, ofTrade(err, command.GetClientRequestId(), connection)
}

func checkWait(timeout time.Duration) error {
	if timeout <= 0 || timeout > 24*time.Hour {
		return invalid("the time to wait must be more than zero and at most 24 hours")
	}
	return nil
}

// ResolveOutcome asks what became of a trade whose answer was lost, for at most 45 seconds. See ResolveOutcomeWithin.
func (s *TradeLockerService) ResolveOutcome(ctx context.Context, lost *TradeOutcomeUnknownError) (*pb.Command, error) {
	return s.ResolveOutcomeWithin(ctx, lost, defaultWait)
}

// ResolveOutcomeWithin waits like WaitForResultWithin, on the connection the trade was sent on. It never sends the trade again.
//
// It returns ErrNoRecord when the service still has no record of the trade after some seconds. That alone does not prove that nothing
// happened: check the positions. It returns the lost trade itself when the service could not be asked in time.
func (s *TradeLockerService) ResolveOutcomeWithin(ctx context.Context, lost *TradeOutcomeUnknownError, timeout time.Duration) (*pb.Command, error) {
	if lost == nil || lost.Operation == "" || lost.ClientRequestID == "" {
		return nil, invalid("the lost trade has no operation or no request id")
	}
	if err := checkWait(timeout); err != nil {
		return nil, ofTrade(err, lost.ClientRequestID, lost.ConnectionID)
	}
	connection, resting, err := s.account.whereSent(ctx, tradeName{lost.Operation, lost.ClientRequestID}, nil, lost.ConnectionID)
	if err != nil {
		return nil, err
	}
	asked := &pb.Command{Operation: lost.Operation, ClientRequestId: lost.ClientRequestID}
	last, err := s.poll(s.account.on(ctx, connection), asked, resting, timeout)
	if last != asked {
		return last, err
	}
	var refused *APIError
	switch {
	case errors.Is(err, ErrInvalidArgument):
		return nil, ofTrade(err, lost.ClientRequestID, "")
	case errors.Is(err, ErrNoRecord):
		return nil, err
	case err == nil || ctx.Err() != nil || errors.As(err, &refused) && askAgain(refused):
		return nil, lost // nobody could be asked in time
	}
	return nil, errors.Join(lost, err)
}

// final says whether the state of a command cannot change any more.
func final(command *pb.Command) bool {
	switch command.GetState() {
	case pb.CommandState_COMPLETED, pb.CommandState_REJECTED, pb.CommandState_EXPIRED_BEFORE_DISPATCH:
		return true
	}
	return false
}

// askAgain says whether a question that failed like this is worth asking again.
func askAgain(failure *APIError) bool {
	if failure.Code == "RATE_LIMITED" || failure.Code == "AUTHORITY_BUSY" {
		return true
	}
	switch failure.StatusCode {
	case codes.Unavailable, codes.DeadlineExceeded:
		return true
	case codes.Internal, codes.Unknown, codes.Canceled:
		return reasonOf(failure.Message) == "" // a broken link
	}
	return false
}

// poll asks for a command until its state is final or the time is over. It returns the given command when it got no answer.
func (s *TradeLockerService) poll(ctx context.Context, last *pb.Command, resting bool, timeout time.Duration) (*pb.Command, error) {
	var failure error
	asked, until, missing := last, time.Now().Add(timeout), time.Time{}
	for wait := 250 * time.Millisecond; ; wait = min(wait*2, time.Second) {
		limited, cancel := context.WithTimeout(ctx, min(max(time.Until(until), 250*time.Millisecond), 10*time.Second))
		answer := new(answer)
		command, err := once(context.WithValue(limited, answerKey{}, answer), s.account, s.account.connectionOf(ctx), s.account.trading.GetCommand,
			&pb.GetCommandRequest{Operation: asked.GetOperation(), ClientRequestId: asked.GetClientRequestId()})
		cancel()
		var refused *APIError
		if errors.As(err, &refused) && refused.Cause != nil && !errors.Is(err, ErrInvalidArgument) && err != ErrClosed && !answer.fromServer(refused.Message) {
			// Made up by the network, whatever its code: the service was not asked.
			err = &APIError{Code: "UNAVAILABLE", StatusCode: codes.Unavailable, Message: refused.Error(), Cause: refused}
		}
		failure = err
		switch {
		case err == nil:
			last, missing = command, time.Time{}
			s.account.noteCommand(command, s.account.connectionOf(ctx))
			if ctx.Err() != nil {
				return last, stopped(ctx) // the caller's stop wins, also over a good answer
			}
			kind := command.GetConfirmedOrder().GetType()
			if final(command) || command.GetState() == pb.CommandState_SUBMITTED && command.GetOrderId() != "" &&
				(resting || asked.GetOperation() == "OrderSend" && (kind == "limit" || kind == "stop")) {
				return last, nil
			}
		case ctx.Err() != nil:
			return last, stopped(ctx)
		case errors.As(err, &refused) && refused.StatusCode == codes.NotFound && strings.HasPrefix(refused.Message, "Command not found"):
			failure = ErrNoRecord
			if missing.IsZero() {
				missing = time.Now()
			} else if time.Since(missing) >= noRecordWait && last == asked {
				return last, ErrNoRecord
			}
		case errors.As(err, &refused) && askAgain(refused):
		default:
			return last, err
		}
		if time.Until(until) <= wait {
			break
		}
		if err := s.account.pause(ctx, wait); err != nil {
			return last, err
		}
	}
	if last == asked && asked.GetState() == pb.CommandState_COMMAND_STATE_UNSPECIFIED {
		return last, failure
	}
	return last, nil // the time is over: the last state, whatever it is
}

// FindPosition finds the open position of a command by the position id the broker gave it. It returns nil when there is none.
func (s *TradeLockerService) FindPosition(ctx context.Context, command *pb.Command) (*pb.Position, error) {
	positions, err := s.Positions(ctx)
	if err != nil {
		return nil, err
	}
	id := positionOf(command)
	for _, position := range positions {
		if id != "" && position.GetId() == id {
			return position, nil
		}
	}
	return nil, nil
}

// positionOf is the only proof that a position belongs to a command: the id the broker gave. A matching size proves nothing.
func positionOf(command *pb.Command) string {
	if id := command.GetPositionId(); id != "" {
		return id
	}
	return command.GetConfirmedPosition().GetId()
}
