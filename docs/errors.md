# Errors

The code on this page is in fragments. They use these imports and the variables `ctx` and `account`, and `service` and `sugar` on top of it:

```go
import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/MetaRPC/GoTradeLocker/tradelocker"
	pb "github.com/MetaRPC/GoTradeLocker/package"
)
```

```go
_, err := account.AccountSummary(ctx)
var refused *tradelocker.APIError
if errors.As(err, &refused) {
	fmt.Println(refused.Code, refused.StatusCode, refused.Message)
}
```

| Field | Meaning |
| :-- | :-- |
| `Code` | a stable reason such as `TERMINAL_INSTANCE_NOT_FOUND`, or the gRPC status name |
| `StatusCode` | the gRPC status |
| `Message` | the text of the service |
| `Cause` | the error below, if any |

Printing or logging an account, service, sugar, stream, sign-in, `Options` or error (`fmt`, `log/slog`) never shows the API key, the sign-in or the connection id. The JSON form of an
error holds everything but `Cause`, the connection id too, so that another process can ask `ResolveOutcome`. The generated messages hide nothing: do not print or log `AuthenticationRequest`
(password, tokens), `AuthenticationReply` and `ConnectRequest` (grant), or `ConnectionData` and `ReconnectData` (connection id). The JSON form of an error has the
connection id; its text has not. Tools that read unexported fields by reflection and do not call `String` (for example go-spew with
`DisableMethods`) show everything. One limit of Go: `fmt` with `%+v` cannot hide `Options` or a sign-in that your own struct
keeps in a lower-case field. Keep a pointer there.

`*TradeOutcomeUnknownError` is also found as an `*APIError`, with the code `TRADE_OUTCOME_UNKNOWN`. See [Trading safely](trading_safety.md).

`ClientRequestID` and `ConnectionID` are set on errors of trading calls; `ConnectionID` also on errors of `Connect`.

| Code | What to do |
| :-- | :-- |
| `TRADE_OUTCOME_UNKNOWN` | call `ResolveOutcome`, then check the positions |
| `TERMINAL_INSTANCE_NOT_FOUND` | the connection is unknown, disconnected or expired: connect again |
| `REAUTHENTICATION_REQUIRED` | the broker no longer accepts the sign-in: sign in again |
| `GRANT_NOT_FOUND` | the grant is unknown, or the account is not part of it: sign in again |
| `API_KEY_INVALID`, `CONTRACTOR_NOT_FOUND` | the API key is wrong |
| `API_KEY_REQUIRED` | a key is needed: there is no trial now |
| `API_KEY_READ_ONLY` | this key cannot sign in, connect, disconnect or trade |
| `INSUFFICIENT_FUNDS` | top up the MetaRPC balance |
| `SESSION_LIMIT_REACHED` | too many open connections: disconnect some. Trial: 3 per sign-in |
| `GRANT_LIMIT_REACHED` | too many sign-ins are kept |
| `CONNECTION_ID_IN_USE` | your own id belongs to another account: use another GUID |
| `CONNECTION_ID_INVALID` | your own id is not a GUID |
| `BILLING_ID_INVALID` | this account cannot be billed: contact support |
| `TRIAL_EXPIRED` | the trial is over: get an API key |
| `TRIAL_RATE_LIMITED`, `TRIAL_CAPACITY_REACHED` | too many trials right now: wait, or use an API key |
| `TRIAL_ACCOUNT_LIMIT` | this broker account used up its trials of today |
| `SYMBOL_NOT_FOUND` | the symbol name is not one of `Symbols` |
| `SYMBOL_AMBIGUOUS` | several symbols have this name: use the exact name or the id |
| `POSITION_NOT_FOUND` | the position is not open |
| `CONNECTION_CLOSED` | the connection this was started on was disconnected, or its id now belongs to another account: start it again |
| `CONNECT_IN_PROGRESS` | a `Connect` with this id has not ended for a minute, so it could not be disconnected: try again |
| `AMBIGUOUS_REQUEST_ID` | the request id was used on several connections: say which with `OnConnection` |
| `RATE_LIMITED`, `AUTHORITY_BUSY` | too many calls: wait and try the read again |
| `SERVICE_STARTING`, `AUTHORITY_UNAVAILABLE`, `PROVIDER_UNAVAILABLE` | the service or the broker cannot be reached: wait and try the read again |
| `CUSTOMER_KEYS_NOT_CONFIGURED` | this deployment takes no customer keys |
| `RECONNECT_UNSUPPORTED` | this deployment cannot rebuild the broker link |
| `REQUIRED_MARGIN_UNSUPPORTED` | TradeLocker cannot tell the margin |
| `HTTP_401`, `HTTP_502`, ... | an answer without a reason, from a proxy for example |
| `EMPTY_REPLY`, `BAD_RESPONSE`, `BAD_DECIMAL` | the answer could not be used |
| `INVALID_ARGUMENT` | a wrong argument. With `ErrInvalidArgument` nothing was sent |
| `CLIENT_CLOSED` | the account object was closed |

Other errors to look for with `errors.Is`:

| Error | Meaning |
| :-- | :-- |
| `ErrInvalidArgument` | a wrong argument; nothing was sent |
| `ErrNoRecord` | `ResolveOutcome` found no record of the trade |
| `ErrClosed` | the account object was closed |
