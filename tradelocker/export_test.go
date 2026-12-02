package tradelocker

import (
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// Only for the tests of this package.

// NewForTest makes an account on another target, without the TLS of NewTradeLockerAccount. Everything else is the same.
func NewForTest(options Options, target string, dial ...grpc.DialOption) (*TradeLockerAccount, error) {
	return newAccount(options, target, dial...)
}

// SetSilence changes the time after which a silent stream is opened again.
func (a *TradeLockerAccount) SetSilence(silence time.Duration) { a.silence = silence }

// PrepareTrade is prepareTrade.
func PrepareTrade[Q proto.Message](request Q) (Q, string, error) { return prepareTrade(request) }

// ParseServer is parseServer.
func ParseServer(given string) (string, bool, error) { return parseServer(given) }

// ResolveKey is resolveKey.
func ResolveKey(given, environment string) (string, error) { return resolveKey(given, environment) }
