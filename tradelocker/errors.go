package tradelocker

import (
	"context"
	"errors"
	"fmt"
	"regexp"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	// ErrInvalidArgument is wrapped by errors about wrong arguments. Nothing was sent.
	ErrInvalidArgument = errors.New("invalid argument")
	// ErrNoRecord means that the service has no record of a trade on the connection it was sent on.
	// That alone does not prove that nothing happened: check the open positions.
	ErrNoRecord = errors.New("the service has no record of this trade; that does not prove that nothing happened: check the open positions")
	// ErrClosed means that the account object was closed.
	ErrClosed error = &APIError{Code: "CLIENT_CLOSED", StatusCode: codes.Canceled, Message: "this account object is closed"}
)

// OutcomeUnknown is the code of TradeOutcomeUnknownError.
const OutcomeUnknown = "TRADE_OUTCOME_UNKNOWN"

// Codes a reconnect callback can get besides the codes of errors.
const (
	StreamEnded  = "STREAM_ENDED"  // the service ended the stream normally
	StreamSilent = "STREAM_SILENT" // no event for 45 seconds
)

// APIError means that a call failed.
type APIError struct {
	// Code is a stable reason such as TERMINAL_INSTANCE_NOT_FOUND, or the name of the gRPC status when there is no reason.
	Code string
	// StatusCode is the gRPC status.
	StatusCode codes.Code
	// Message is the text of the service.
	Message string
	// Cause is the error below, if any. It is not part of the JSON form; everything else is.
	Cause error `json:"-"`
	// ClientRequestID names the trade. Every error of a trading call has it, also when nothing was sent.
	ClientRequestID string
	// ConnectionID is the connection of a trading call or of Connect. Keep it private.
	ConnectionID string
}

// Error never shows the connection id.
func (e APIError) Error() string {
	if e.Message == "" {
		return e.Code
	}
	if reasonOf(e.Message) == e.Code {
		return e.Message
	}
	return e.Code + ": " + e.Message
}

// GoString is Error, for %#v.
func (e APIError) GoString() string { return e.Error() }

// Unwrap gives the cause.
func (e APIError) Unwrap() error { return e.Cause }

// TradeOutcomeUnknownError means that a trading call lost its answer. The trade may or may not have happened. It was NOT sent again.
//
// Ask ResolveOutcome and check the open positions before doing anything else.
// errors.As also finds it as an *APIError with the code TRADE_OUTCOME_UNKNOWN.
type TradeOutcomeUnknownError struct {
	APIError // with ClientRequestID and ConnectionID
	// Operation is the trading call, for example OrderSend.
	Operation string
}

// NewTradeOutcomeUnknown makes the error again from values your program saved, so that ResolveOutcome can be asked after a restart.
func NewTradeOutcomeUnknown(operation, clientRequestID, connectionID string) *TradeOutcomeUnknownError {
	return newTradeOutcomeUnknown(operation, clientRequestID, canonical(connectionID), codes.Unknown, nil)
}

// Unwrap gives the embedded APIError.
func (e *TradeOutcomeUnknownError) Unwrap() error { return &e.APIError }

func newTradeOutcomeUnknown(operation, requestID, connectionID string, code codes.Code, cause error) *TradeOutcomeUnknownError {
	return &TradeOutcomeUnknownError{
		APIError: APIError{
			Code:       OutcomeUnknown,
			StatusCode: code,
			Message: fmt.Sprintf("%s: the result of %s %s is not known (%s); it may or may not have been executed and was not sent again",
				OutcomeUnknown, operation, requestID, statusName(code)),
			Cause:           cause,
			ClientRequestID: requestID,
			ConnectionID:    connectionID,
		},
		Operation: operation,
	}
}

// ofTrade adds the request id and the connection to an error of a trading call. Shared errors are not changed.
// afterSending is an error of a helper that has already sent a trade: whatever it is, the outcome of the trade is not known to the caller,
// and the request id must not be lost. The end of the caller's context stays visible in the text only, so that code that ignores
// cancelled calls does not ignore the trade.
func afterSending(err error, operation, requestID, connectionID string) error {
	var lost *TradeOutcomeUnknownError
	if err == nil || errors.As(err, &lost) {
		return err
	}
	cause := err
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		cause = errors.New(err.Error())
	}
	return newTradeOutcomeUnknown(operation, requestID, connectionID, status.Code(err), cause)
}

func ofTrade(err error, requestID, connectionID string) error {
	failure, plain := err.(*APIError)
	if !plain {
		return err // a TradeOutcomeUnknownError has them already
	}
	copied := *failure
	if err == ErrClosed {
		copied.Cause = ErrClosed
	}
	if copied.ClientRequestID == "" {
		copied.ClientRequestID = requestID
	}
	if copied.ConnectionID == "" {
		copied.ConnectionID = connectionID
	}
	return &copied
}

// outcomeUnknown says whether nobody can tell, after this status, if a trade was executed.
func outcomeUnknown(code codes.Code) bool {
	switch code {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Unknown, codes.Internal, codes.Canceled:
		return true
	}
	return false
}

// fromRPC turns a gRPC error into an APIError. When the caller cancelled or the time was over, errors.Is finds
// context.Canceled or context.DeadlineExceeded in it.
func fromRPC(ctx context.Context, err error) *APIError {
	st := status.Convert(err)
	result := &APIError{Code: reasonOf(st.Message()), StatusCode: st.Code(), Message: st.Message(), Cause: err}
	if result.Code == "" {
		result.Code = statusName(st.Code())
	}
	if st.Code() == codes.DeadlineExceeded {
		result.Cause = context.DeadlineExceeded // the server may notice the end of the time before the context does
	} else if st.Code() == codes.Canceled && ctx.Err() != nil {
		result.Cause = ctx.Err()
	}
	return result
}

// stopped is the error of a call that could not start because the caller's context had already ended.
func stopped(ctx context.Context) *APIError {
	code := status.FromContextError(ctx.Err()).Code()
	return &APIError{Code: statusName(code), StatusCode: code, Message: ctx.Err().Error(), Cause: ctx.Err()}
}

func invalid(format string, values ...any) error {
	return &APIError{Code: "INVALID_ARGUMENT", StatusCode: codes.InvalidArgument, Message: fmt.Sprintf(format, values...), Cause: ErrInvalidArgument}
}

var reasonPattern = regexp.MustCompile(`^([A-Z0-9_]{3,})(?::|$)`)

// reasonOf is the REASON of a "REASON: text" detail, or of a detail that is the reason alone, or "".
func reasonOf(detail string) string {
	if found := reasonPattern.FindStringSubmatch(detail); found != nil {
		return found[1]
	}
	return ""
}

var statusNames = map[codes.Code]string{
	codes.OK: "OK", codes.Canceled: "CANCELLED", codes.Unknown: "UNKNOWN", codes.InvalidArgument: "INVALID_ARGUMENT",
	codes.DeadlineExceeded: "DEADLINE_EXCEEDED", codes.NotFound: "NOT_FOUND", codes.AlreadyExists: "ALREADY_EXISTS",
	codes.PermissionDenied: "PERMISSION_DENIED", codes.ResourceExhausted: "RESOURCE_EXHAUSTED",
	codes.FailedPrecondition: "FAILED_PRECONDITION", codes.Aborted: "ABORTED", codes.OutOfRange: "OUT_OF_RANGE",
	codes.Unimplemented: "UNIMPLEMENTED", codes.Internal: "INTERNAL", codes.Unavailable: "UNAVAILABLE",
	codes.DataLoss: "DATA_LOSS", codes.Unauthenticated: "UNAUTHENTICATED",
}

func statusName(code codes.Code) string {
	if name, known := statusNames[code]; known {
		return name
	}
	return fmt.Sprintf("STATUS_%d", uint32(code))
}
