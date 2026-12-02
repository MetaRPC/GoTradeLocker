package tradelocker

import (
	"crypto/rand"
	"encoding/hex"
	"regexp"
	"strings"

	pb "github.com/MetaRPC/GoTradeLocker/package"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

var (
	decimalPattern   = regexp.MustCompile(`^-?[0-9]+(\.[0-9]+)?$`)
	replyPattern     = regexp.MustCompile(`^[+-]?[0-9]+(\.[0-9]+)?([eE][+-]?[0-9]+)?$`)
	requestIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{8,100}$`)
)

// Dec makes the decimal of a request from plain decimal text such as "1000" or "1.10001". Nothing is rounded.
// Text that is not a plain decimal ("", "1e3", "1,5", "NaN") is refused. There is no float version on purpose.
func Dec(text string) (*pb.DecimalValue, error) {
	if !decimalPattern.MatchString(text) {
		return nil, invalid("%q is not a plain decimal such as 1.10001", text)
	}
	return &pb.DecimalValue{Value: text}, nil
}

// Text is the decimal text of a reply, or "" when the provider did not send it. "" never means zero.
func Text(value *pb.DecimalValue) (string, error) {
	text := value.GetValue()
	if text != "" && !replyPattern.MatchString(text) {
		return "", &APIError{Code: "BAD_DECIMAL", Message: "the service sent a value that is not a decimal"}
	}
	return text, nil
}

// prepareTrade copies and checks a trading request and gives it a request id when it has none.
func prepareTrade[Q proto.Message](request Q) (copied Q, requestID string, err error) {
	if !request.ProtoReflect().IsValid() {
		return copied, newRequestID(), invalid("the request is nil")
	}
	copied = proto.Clone(request).(Q)
	message := copied.ProtoReflect()
	field := message.Descriptor().Fields().ByName("client_request_id")
	requestID = message.Get(field).String()
	if requestID == "" {
		requestID = newRequestID()
		message.Set(field, protoreflect.ValueOfString(requestID))
	}
	if !requestIDPattern.MatchString(requestID) {
		return copied, requestID, invalid("the client request id must be 8 to 100 characters of A-Z a-z 0-9 _ -")
	}
	if err := checkTrade(copied); err != nil {
		return copied, requestID, err
	}
	// A request that cannot be written must not look like a trade that lost its answer.
	if _, err := proto.Marshal(copied); err != nil {
		return copied, requestID, invalid("%v", err)
	}
	return copied, requestID, nil
}

// checkTrade refuses a trading request the service would refuse anyway.
func checkTrade(request proto.Message) error {
	switch r := request.(type) {
	case *pb.PlaceOrderRequest:
		switch {
		case r.GetSymbolId() == "":
			return invalid("the symbol id is empty")
		case r.GetSide() != "buy" && r.GetSide() != "sell":
			return invalid("side must be buy or sell")
		case r.GetType() != "market" && r.GetType() != "limit" && r.GetType() != "stop":
			return invalid("type must be market, limit or stop")
		case r.GetQuantity() == nil:
			return invalid("the quantity is needed")
		case r.GetType() == "market" && r.GetPrice() != nil:
			return invalid("a market order has no price")
		case r.GetType() != "market" && r.GetPrice() == nil:
			return invalid("price is required for limit and stop orders")
		}
	case *pb.CancelOrderRequest:
		if r.GetOrderId() == "" {
			return invalid("the order id is empty")
		}
	case *pb.ModifyOrderRequest:
		if r.GetOrderId() == "" {
			return invalid("the order id is empty")
		}
		if r.GetQuantity() == nil && r.GetPrice() == nil && r.GetStopLoss() == nil && r.GetTakeProfit() == nil {
			return invalid("there is nothing to change")
		}
	case *pb.ClosePositionRequest:
		if r.GetPositionId() == "" {
			return invalid("the position id is empty")
		}
		if r.GetQuantity() == nil {
			return invalid("the quantity to close is needed; TradeLockerSugar.Close reads it for you")
		}
	case *pb.ModifyPositionRequest:
		if r.GetPositionId() == "" {
			return invalid("the position id is empty")
		}
		if r.GetStopLoss() == nil && r.GetTakeProfit() == nil {
			return invalid("there is nothing to change")
		}
	}
	return checkDecimals(request.ProtoReflect())
}

// checkDecimals refuses a request with a value that is not a plain decimal above zero, or with an empty protection change.
func checkDecimals(message protoreflect.Message) (err error) {
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		if field.Message() == nil || field.IsList() || field.IsMap() {
			return true
		}
		switch part := value.Message().Interface().(type) {
		case *pb.DecimalValue:
			if _, err = Dec(part.GetValue()); err == nil && !positive(part.GetValue()) {
				err = invalid("%s must be more than zero", field.Name())
			}
		case *pb.ProtectionChange:
			if part.GetValue() == nil && !part.GetClear() {
				err = invalid("%s needs a value or clear", field.Name())
			} else {
				err = checkDecimals(part.ProtoReflect())
			}
		}
		return err == nil
	})
	return err
}

// positive says whether decimal text that Dec accepts is more than zero.
func positive(text string) bool {
	return !strings.HasPrefix(text, "-") && strings.ContainsAny(text, "123456789")
}

func newGUID() string {
	text := newRequestID()
	return text[:8] + "-" + text[8:12] + "-" + text[12:16] + "-" + text[16:20] + "-" + text[20:]
}

func newRequestID() string {
	var bytes [16]byte
	_, _ = rand.Read(bytes[:]) // never fails: it ends the program instead
	bytes[6], bytes[8] = bytes[6]&0x0f|0x40, bytes[8]&0x3f|0x80
	return hex.EncodeToString(bytes[:])
}
