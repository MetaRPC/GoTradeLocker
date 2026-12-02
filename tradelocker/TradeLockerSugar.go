package tradelocker

import (
	"context"
	"errors"
	"math/big"
	"time"

	pb "github.com/MetaRPC/GoTradeLocker/package"
	"google.golang.org/grpc/codes"
)

// TradeOption adds something to a trade of TradeLockerSugar.
type TradeOption func(*tradeOptions)

type tradeOptions struct {
	stopLoss, takeProfit, requestID *string
}

// WithStopLoss sets the stop loss price.
func WithStopLoss(price string) TradeOption { return func(o *tradeOptions) { o.stopLoss = &price } }

// WithTakeProfit sets the take profit price.
func WithTakeProfit(price string) TradeOption { return func(o *tradeOptions) { o.takeProfit = &price } }

// WithRequestID sets your own request id: 8 to 100 characters of A-Z a-z 0-9 _ -.
func WithRequestID(id string) TradeOption { return func(o *tradeOptions) { o.requestID = &id } }

// TradeLockerSugar offers one-line trading helpers on top of TradeLockerService. Quantities are UNITS, not lots.
type TradeLockerSugar struct {
	service *TradeLockerService
}

// String hides everything private.
func (s *TradeLockerSugar) String() string {
	return "TradeLockerSugar(" + s.service.account.server + ")"
}

// GoString is String, for %#v.
func (s *TradeLockerSugar) GoString() string { return s.String() }

// NewTradeLockerSugar makes the top layer.
func NewTradeLockerSugar(service *TradeLockerService) *TradeLockerSugar {
	return &TradeLockerSugar{service: service}
}

// Service is the layer below.
func (s *TradeLockerSugar) Service() *TradeLockerService { return s.service }

// BuyMarket buys at market. It takes WithRequestID only; use Protect for a stop loss or take profit.
func (s *TradeLockerSugar) BuyMarket(ctx context.Context, symbol, units string, options ...TradeOption) (*pb.Command, error) {
	return s.market(ctx, "buy", symbol, units, options)
}

// SellMarket sells at market. It takes WithRequestID only; use Protect for a stop loss or take profit.
func (s *TradeLockerSugar) SellMarket(ctx context.Context, symbol, units string, options ...TradeOption) (*pb.Command, error) {
	return s.market(ctx, "sell", symbol, units, options)
}

// BuyLimit places a buy limit.
func (s *TradeLockerSugar) BuyLimit(ctx context.Context, symbol, units, price string, options ...TradeOption) (*pb.Command, error) {
	return s.pending(ctx, "buy", "limit", symbol, units, price, options)
}

// SellLimit places a sell limit.
func (s *TradeLockerSugar) SellLimit(ctx context.Context, symbol, units, price string, options ...TradeOption) (*pb.Command, error) {
	return s.pending(ctx, "sell", "limit", symbol, units, price, options)
}

// BuyStop places a buy stop.
func (s *TradeLockerSugar) BuyStop(ctx context.Context, symbol, units, price string, options ...TradeOption) (*pb.Command, error) {
	return s.pending(ctx, "buy", "stop", symbol, units, price, options)
}

// SellStop places a sell stop.
func (s *TradeLockerSugar) SellStop(ctx context.Context, symbol, units, price string, options ...TradeOption) (*pb.Command, error) {
	return s.pending(ctx, "sell", "stop", symbol, units, price, options)
}

// MarketResult is what became of a market order.
type MarketResult struct {
	// Command is the last state of the order. COMPLETED means processed, not filled in full.
	Command *pb.Command
	// Position is the open position that belongs to the order, with its real size. nil means that none is known to belong to it: the
	// broker gave no position id, or the position is not open. One may be open all the same: look at Candidates and OlderChanged.
	Position *pb.Position
	// Existed means that the position was there before the order. On an account that nets positions an order can make an older position
	// larger or smaller, or turn it around. Then the stop loss and the size are not this order's alone.
	Existed bool
	// Filled is how many units this order added to the position. "" means "cannot tell": for example when the order worked against an
	// older position, or when more units came than were ordered.
	Filled string
	// Candidates are positions of the symbol that are new or changed, when the broker gave no position id. They can belong to another
	// trade, so do not change or close them because of this order. A matching size proves nothing.
	Candidates []*pb.Position
	// OlderChanged are positions of the symbol, as they were before the order, that are gone or smaller now. On an account that nets
	// positions this order can have done that, and another trade can have done it too: it cannot be told.
	OlderChanged []*pb.Position
}

// BuyMarketAndWait buys at market, waits for the result and looks for the position. It takes WithRequestID only.
//
// The position is found only by the id the broker gave. Without an id the result has Candidates instead.
//
// When the order was sent but a later step failed, or the context ended, the error is a TradeOutcomeUnknownError with the request id,
// and the result comes with it.
func (s *TradeLockerSugar) BuyMarketAndWait(ctx context.Context, symbol, units string, options ...TradeOption) (*MarketResult, error) {
	return s.marketAndWait(ctx, "buy", symbol, units, options)
}

// SellMarketAndWait is BuyMarketAndWait for a sale.
func (s *TradeLockerSugar) SellMarketAndWait(ctx context.Context, symbol, units string, options ...TradeOption) (*MarketResult, error) {
	return s.marketAndWait(ctx, "sell", symbol, units, options)
}

func (s *TradeLockerSugar) marketAndWait(ctx context.Context, side, symbol, units string, options []TradeOption) (*MarketResult, error) {
	ctx = s.service.account.pin(ctx)
	before := map[string]*pb.Position{}
	positions, err := s.service.PositionsOf(ctx, symbol)
	if err != nil {
		return nil, err // nothing was sent
	}
	for _, position := range positions {
		before[position.GetId()] = position
	}
	command, err := s.market(ctx, side, symbol, units, options)
	if err != nil {
		return nil, err
	}
	result := &MarketResult{Command: command}
	err = s.findMarketPosition(ctx, result, side, symbol, units, before)
	if err == nil && ctx.Err() != nil {
		err = stopped(ctx) // the caller's stop wins, also over a good answer
	}
	requestID, connection := command.GetClientRequestId(), s.service.account.connectionOf(ctx)
	switch result.Command.GetState() {
	case pb.CommandState_REJECTED, pb.CommandState_EXPIRED_BEFORE_DISPATCH: // nothing was executed, and that is certain
		return result, ofTrade(err, requestID, connection)
	}
	return result, afterSending(err, "OrderSend", requestID, connection)
}

func (s *TradeLockerSugar) findMarketPosition(ctx context.Context, result *MarketResult, side, symbol, units string, before map[string]*pb.Position) error {
	command, err := s.service.WaitForResult(ctx, result.Command)
	result.Command = command
	if err != nil {
		return err
	}
	switch command.GetState() {
	case pb.CommandState_REJECTED, pb.CommandState_EXPIRED_BEFORE_DISPATCH:
		return nil
	}
	// A new position can take a moment to appear.
	for attempt := 0; ; attempt++ {
		positions, err := s.service.PositionsOf(ctx, symbol)
		if err != nil {
			return err
		}
		id, now := positionOf(command), map[string]*pb.Position{}
		result.Candidates, result.OlderChanged = nil, nil
		for _, position := range positions {
			now[position.GetId()] = position
			old, existed := before[position.GetId()]
			switch {
			case id != "" && position.GetId() == id:
				result.Position, result.Existed, result.Filled = position, existed, filled(old, position, side, units)
			case id == "" && (!existed || old.GetQuantity().GetValue() != position.GetQuantity().GetValue() || old.GetSide() != position.GetSide()):
				result.Candidates = append(result.Candidates, position)
			}
		}
		for oldID, old := range before {
			if position, open := now[oldID]; !open || position.GetSide() != old.GetSide() || smaller(position, old) {
				result.OlderChanged = append(result.OlderChanged, old)
			}
		}
		if result.Position != nil || len(result.Candidates)+len(result.OlderChanged) > 0 || attempt == 5 {
			return nil
		}
		if err := s.service.account.pause(ctx, 400*time.Millisecond); err != nil {
			return err
		}
	}
}

// smaller says whether a position has fewer units than before, or a size that cannot be read.
func smaller(now, old *pb.Position) bool {
	size, good := new(big.Rat).SetString(now.GetQuantity().GetValue())
	earlier, also := new(big.Rat).SetString(old.GetQuantity().GetValue())
	return !good || !also || size.Cmp(earlier) < 0
}

// filled is how many units an order of the given side and size added to a position, or "" when that cannot be told.
func filled(old, now *pb.Position, side, ordered string) string {
	if now.GetSide() != side || old != nil && old.GetSide() != side {
		return ""
	}
	size, good := new(big.Rat).SetString(now.GetQuantity().GetValue())
	most, also := new(big.Rat).SetString(ordered)
	if !good || !also {
		return ""
	}
	if old != nil {
		earlier, good := new(big.Rat).SetString(old.GetQuantity().GetValue())
		if !good {
			return ""
		}
		size.Sub(size, earlier)
	}
	if size.Sign() <= 0 || size.Cmp(most) > 0 { // more than ordered: another trade is in it
		return ""
	}
	if old == nil {
		return now.GetQuantity().GetValue()
	}
	digits, exact := size.FloatPrec()
	if !exact {
		return ""
	}
	return size.FloatString(digits)
}

// Protect sets the stop loss and/or take profit of a position (WithStopLoss, WithTakeProfit). A value left out is not changed.
func (s *TradeLockerSugar) Protect(ctx context.Context, positionID string, options ...TradeOption) (*pb.Command, error) {
	o, err := collect(options)
	if err != nil {
		return nil, err
	}
	if positionID == "" {
		return nil, invalid("the position id is empty")
	}
	if o.stopLoss == nil && o.takeProfit == nil {
		return nil, invalid("Protect needs WithStopLoss, WithTakeProfit or both")
	}
	request := &pb.ModifyPositionRequest{PositionId: positionID, ClientRequestId: value(o.requestID)}
	if o.stopLoss != nil {
		request.StopLoss = &pb.ProtectionChange{Change: &pb.ProtectionChange_Value{Value: &pb.DecimalValue{Value: *o.stopLoss}}}
	}
	if o.takeProfit != nil {
		request.TakeProfit = &pb.ProtectionChange{Change: &pb.ProtectionChange_Value{Value: &pb.DecimalValue{Value: *o.takeProfit}}}
	}
	return s.service.account.PositionModify(ctx, request) // checks the decimals
}

// ClearProtection removes the stop loss and/or the take profit of a position. It takes WithRequestID only.
func (s *TradeLockerSugar) ClearProtection(ctx context.Context, positionID string, stopLoss, takeProfit bool, options ...TradeOption) (*pb.Command, error) {
	o, err := collectID(options)
	if err != nil {
		return nil, err
	}
	if !stopLoss && !takeProfit {
		return nil, invalid("there is nothing to clear")
	}
	request := &pb.ModifyPositionRequest{PositionId: positionID, ClientRequestId: value(o.requestID)}
	if stopLoss {
		request.StopLoss = &pb.ProtectionChange{Change: &pb.ProtectionChange_Clear{Clear: true}}
	}
	if takeProfit {
		request.TakeProfit = &pb.ProtectionChange{Change: &pb.ProtectionChange_Clear{Clear: true}}
	}
	return s.service.account.PositionModify(ctx, request)
}

// Close closes a whole position. It first reads how large the position is. It takes WithRequestID only.
// For a position that is not open the error has the code POSITION_NOT_FOUND and nothing is sent.
func (s *TradeLockerSugar) Close(ctx context.Context, positionID string, options ...TradeOption) (*pb.Command, error) {
	o, err := collectID(options)
	if err == nil && positionID == "" {
		err = invalid("the position id is empty")
	}
	requestID := value(o.requestID)
	if requestID == "" {
		requestID = newRequestID()
	}
	ctx = s.service.account.pin(ctx)
	if err == nil && !requestIDPattern.MatchString(requestID) {
		err = invalid("the client request id must be 8 to 100 characters of A-Z a-z 0-9 _ -")
	}
	var positions []*pb.Position
	if err == nil {
		positions, err = s.service.Positions(ctx)
	}
	if err == nil {
		for _, position := range positions {
			if position.GetId() == positionID {
				return s.closeQuantity(ctx, positionID, position.GetQuantity(), requestID)
			}
		}
		err = &APIError{Code: "POSITION_NOT_FOUND", StatusCode: codes.NotFound, Message: "POSITION_NOT_FOUND: " + positionID}
	}
	return nil, ofTrade(err, requestID, s.service.account.connectionOf(ctx))
}

// ClosePart closes the given units of a position. It takes WithRequestID only.
func (s *TradeLockerSugar) ClosePart(ctx context.Context, positionID, units string, options ...TradeOption) (*pb.Command, error) {
	quantity, err := Dec(units)
	if err != nil {
		return nil, err
	}
	o, err := collectID(options)
	if err != nil {
		return nil, err
	}
	return s.closeQuantity(ctx, positionID, quantity, value(o.requestID))
}

// CloseResult is what became of one position of CloseAll.
type CloseResult struct {
	PositionID string
	// ClientRequestID names the close. It is empty when it was not attempted.
	ClientRequestID string
	// Command is the answer, if there was one. Look at its state: a refused close is REJECTED.
	Command *pb.Command
	// Err is the error, if there was no answer.
	Err error
	// Attempted is false for the positions after the one that made CloseAll stop. Nothing was sent for them.
	Attempted bool
}

// CloseAll closes every open position of the account, one after another, and returns one result per position, also with an error.
//
// A refused close does not stop it. It stops after a close whose outcome is not known, with a TradeOutcomeUnknownError, and when the
// context ends. Then the error is also a TradeOutcomeUnknownError, of the first close without a final answer, if there is one.
// Positions closed before that stay closed.
func (s *TradeLockerSugar) CloseAll(ctx context.Context) ([]CloseResult, error) {
	ctx = s.service.account.pin(ctx)
	positions, err := s.service.Positions(ctx)
	if err != nil {
		return nil, err
	}
	return s.closeEach(ctx, positions)
}

// CloseAllOf is CloseAll for the positions of one symbol.
func (s *TradeLockerSugar) CloseAllOf(ctx context.Context, symbol string) ([]CloseResult, error) {
	ctx = s.service.account.pin(ctx)
	positions, err := s.service.PositionsOf(ctx, symbol)
	if err != nil {
		return nil, err
	}
	return s.closeEach(ctx, positions)
}

func (s *TradeLockerSugar) closeEach(ctx context.Context, positions []*pb.Position) ([]CloseResult, error) {
	results := make([]CloseResult, len(positions))
	for i, position := range positions {
		results[i].PositionID = position.GetId()
	}
	for i, position := range positions {
		if err := s.service.account.ready(ctx); err != nil {
			return results, s.stoppedClosing(ctx, results, err)
		}
		result := &results[i]
		result.Attempted, result.ClientRequestID = true, newRequestID()
		result.Command, result.Err = s.closeQuantity(ctx, position.GetId(), position.GetQuantity(), result.ClientRequestID)
		var lost *TradeOutcomeUnknownError
		if errors.As(result.Err, &lost) {
			return results, lost
		}
		if result.Command.GetState() == pb.CommandState_EXECUTION_UNKNOWN {
			return results, newTradeOutcomeUnknown("PositionClose", result.ClientRequestID, s.service.account.connectionOf(ctx), codes.Unknown, errors.New("the broker did not say what became of it"))
		}
	}
	if err := s.service.account.ready(ctx); err != nil {
		return results, s.stoppedClosing(ctx, results, err) // the caller's stop wins, also over good answers
	}
	return results, nil
}

// stoppedClosing is the error of a CloseAll that was stopped. "Stopped" alone would say that nothing is open any more, so it is right only
// when every close that was sent has a final answer.
func (s *TradeLockerSugar) stoppedClosing(ctx context.Context, results []CloseResult, stop error) error {
	for _, result := range results {
		if result.Command != nil && !final(result.Command) {
			return afterSending(stop, "PositionClose", result.ClientRequestID, s.service.account.connectionOf(ctx))
		}
	}
	return stop
}

func (s *TradeLockerSugar) closeQuantity(ctx context.Context, positionID string, quantity *pb.DecimalValue, requestID string) (*pb.Command, error) {
	return s.service.account.PositionClose(ctx, &pb.ClosePositionRequest{PositionId: positionID, Quantity: quantity, ClientRequestId: requestID})
}

func (s *TradeLockerSugar) market(ctx context.Context, side, symbol, units string, options []TradeOption) (*pb.Command, error) {
	o, err := collectID(options)
	if err != nil {
		return nil, err
	}
	return s.service.Order(ctx, OrderParams{Symbol: symbol, Side: side, Type: "market", Quantity: units, ClientRequestID: value(o.requestID)})
}

func (s *TradeLockerSugar) pending(ctx context.Context, side, kind, symbol, units, price string, options []TradeOption) (*pb.Command, error) {
	o, err := collect(options)
	if err != nil {
		return nil, err
	}
	return s.service.Order(ctx, OrderParams{Symbol: symbol, Side: side, Type: kind, Quantity: units, Price: price,
		StopLoss: value(o.stopLoss), TakeProfit: value(o.takeProfit), ClientRequestID: value(o.requestID)})
}

// collect refuses an option that was given with an empty value: an empty stop loss must not mean "no stop loss" by accident.
func collect(options []TradeOption) (tradeOptions, error) {
	var o tradeOptions
	for _, option := range options {
		if option != nil {
			option(&o)
		}
	}
	for _, given := range []*string{o.stopLoss, o.takeProfit, o.requestID} {
		if given != nil && *given == "" {
			return o, invalid("a trade option was given an empty value")
		}
	}
	return o, nil
}

// collectID is collect for the calls that take WithRequestID only.
func collectID(options []TradeOption) (tradeOptions, error) {
	o, err := collect(options)
	if err == nil && (o.stopLoss != nil || o.takeProfit != nil) {
		err = invalid("this call takes no stop loss or take profit; use Protect on the open position")
	}
	return o, err
}

func value(text *string) string {
	if text == nil {
		return ""
	}
	return *text
}
