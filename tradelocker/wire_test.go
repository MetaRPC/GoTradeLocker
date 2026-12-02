package tradelocker_test

// What really goes over the wire. grpc-go can send a call again by itself: a retry policy from a service config, or its
// "transparent" retry after a refused stream or a GOAWAY. None of that may ever replay a trading call.

import (
	"bytes"
	"io"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	pb "github.com/MetaRPC/GoTradeLocker/package"
	"github.com/MetaRPC/GoTradeLocker/tradelocker"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
	"google.golang.org/grpc/serviceconfig"
)

const retryEverything = `{"methodConfig":[{"name":[{}],"retryPolicy":{"maxAttempts":5,"initialBackoff":"0.01s","maxBackoff":"0.02s","backoffMultiplier":1,"retryableStatusCodes":["UNAVAILABLE"]}}]}`

func TestARetryPolicyCannotReplayATrade(t *testing.T) {
	t.Run("default config", func(t *testing.T) {
		tradesAreSentOnce(t, startOnSocket(t, grpc.WithDefaultServiceConfig(retryEverything)))
	})
	t.Run("config from the resolver", func(t *testing.T) {
		listener := listen(t)
		names := manual.NewBuilderWithScheme("test")
		parsed := false
		names.BuildCallback = func(_ resolver.Target, connection resolver.ClientConn, _ resolver.BuildOptions) {
			var config *serviceconfig.ParseResult = connection.ParseServiceConfig(retryEverything)
			parsed = config.Err == nil && config.Config != nil
			_ = connection.UpdateState(resolver.State{Addresses: []resolver.Address{{Addr: listener.Addr().String()}}, ServiceConfig: config})
		}
		tradesAreSentOnce(t, startOn(t, listener, tradelocker.Options{}, "test:///service", grpc.WithResolvers(names)))
		same(t, true, parsed)
	})
}

func tradesAreSentOnce(t *testing.T, e *env) {
	e.tradeFailure = codes.Unavailable
	for _, name := range tradeNames {
		command, err := trades(e.account)[name](e.ctx)
		lostTrade(t, command, err)
		time.Sleep(60 * time.Millisecond)
		same(t, 1, e.count(name), name)
	}
}

// rawServer is a bare HTTP/2 server. It reads each whole request, notes it and then does answer.
type rawServer struct {
	mu       sync.Mutex
	requests map[string][]int // path -> bytes of every request with a body
}

type rawCall struct {
	*http2.Framer
	connection net.Conn
	stream     uint32
}

func (c rawCall) headers(end bool, pairs ...string) {
	var block bytes.Buffer
	encoder := hpack.NewEncoder(&block)
	for i := 0; i < len(pairs); i += 2 {
		_ = encoder.WriteField(hpack.HeaderField{Name: pairs[i], Value: pairs[i+1]})
	}
	_ = c.WriteHeaders(http2.HeadersFrameParam{StreamID: c.stream, BlockFragment: block.Bytes(), EndHeaders: true, EndStream: end})
}

func (s *rawServer) serve(connection net.Conn, answer func(rawCall)) {
	defer connection.Close()
	preface := make([]byte, len(http2.ClientPreface))
	if _, err := io.ReadFull(connection, preface); err != nil {
		return
	}
	framer := http2.NewFramer(connection, connection)
	framer.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
	_ = framer.WriteSettings()
	paths, sizes := map[uint32]string{}, map[uint32]int{}
	for {
		frame, err := framer.ReadFrame()
		if err != nil {
			return
		}
		switch f := frame.(type) {
		case *http2.SettingsFrame:
			if !f.IsAck() {
				_ = framer.WriteSettingsAck()
			}
		case *http2.PingFrame:
			if !f.IsAck() {
				_ = framer.WritePing(true, f.Data)
			}
		case *http2.MetaHeadersFrame:
			paths[f.StreamID] = f.PseudoValue("path")
		case *http2.DataFrame:
			sizes[f.StreamID] += len(f.Data())
			if f.StreamEnded() {
				s.mu.Lock()
				s.requests[paths[f.StreamID]] = append(s.requests[paths[f.StreamID]], sizes[f.StreamID])
				s.mu.Unlock()
				answer(rawCall{framer, connection, f.StreamID})
			}
		}
	}
}

func TestARefusalOfTheServerIsARefusal(t *testing.T) {
	for what, answer := range map[string]func(rawCall){
		"after headers": func(c rawCall) {
			c.headers(false, ":status", "200", "content-type", "application/grpc")
			c.headers(true, "grpc-status", "8", "grpc-message", "AUTHORITY_BUSY: wait")
		},
		"at once": func(c rawCall) {
			c.headers(true, ":status", "200", "content-type", "application/grpc", "grpc-status", "7", "grpc-message", "API_KEY_READ_ONLY")
		},
	} {
		t.Run(what, func(t *testing.T) {
			account, _ := rawAccount(t, answer)
			_, err := trades(account)["OrderSend"](t.Context())
			same(t, true, refused(t, err).StatusCode == codes.ResourceExhausted || refused(t, err).Code == "API_KEY_READ_ONLY")
		})
	}
}

// madeUp are answers of the network, not of the service. Their codes look like refusals.
var madeUp = map[string]func(rawCall){
	"a calm down reset": func(c rawCall) { _ = c.WriteRSTStream(c.stream, http2.ErrCodeEnhanceYourCalm) },
	"a security reset":  func(c rawCall) { _ = c.WriteRSTStream(c.stream, http2.ErrCodeInadequateSecurity) },
	"a 401 page":        func(c rawCall) { c.headers(true, ":status", "401", "content-type", "text/html") },
	"a 403 page":        func(c rawCall) { c.headers(true, ":status", "403", "content-type", "text/html") },
	"a 404 page":        func(c rawCall) { c.headers(true, ":status", "404", "content-type", "text/html") },
}

func TestAMadeUpAnswerToConnectKeepsTheID(t *testing.T) {
	for what, answer := range madeUp {
		t.Run(what, func(t *testing.T) {
			account, _ := rawAccount(t, answer)
			_, err := account.ConnectWithGrant(t.Context(), "42", "grant-1")
			tried := refused(t, err).ConnectionID
			same(t, true, slices.Equal([]string{tried}, account.ConnectionIDs()), "it may be open and billed")
			_, err = account.ConnectWithGrant(t.Context(), "42", "grant-1")
			same(t, tried, refused(t, err).ConnectionID, "the same id again")
		})
	}
	account, _ := rawAccount(t, func(c rawCall) {
		c.headers(true, ":status", "200", "content-type", "application/grpc", "grpc-status", "7", "grpc-message", "INSUFFICIENT_FUNDS: no")
	})
	_, err := account.ConnectWithGrant(t.Context(), "42", "grant-1")
	same(t, "INSUFFICIENT_FUNDS", refused(t, err).Code)
	same(t, 0, len(account.ConnectionIDs()), "the service itself said no")
}

func TestAMadeUpAnswerNeverTurnsALostTradeIntoARefusal(t *testing.T) {
	for what, answer := range madeUp {
		t.Run(what, func(t *testing.T) {
			t.Parallel()
			account, server := rawAccount(t, answer)
			service := tradelocker.NewTradeLockerService(account)
			lost := tradelocker.NewTradeOutcomeUnknown("OrderSend", "request-1", "")
			_, err := service.ResolveOutcomeWithin(t.Context(), lost, 1500*time.Millisecond)
			same(t, true, err == error(lost), what)
			command, err := service.WaitForResultWithin(t.Context(), &pb.Command{Operation: "OrderSend", ClientRequestId: "request-1", State: pb.CommandState_SUBMITTED}, 1500*time.Millisecond)
			ok(t, err)
			same(t, pb.CommandState_SUBMITTED, command.State)
			server.mu.Lock()
			defer server.mu.Unlock()
			for path, calls := range server.requests {
				same(t, true, len(calls) >= 4, path, "it asks again")
			}
		})
	}
}

// rawAccount is an account on a rawServer.
func rawAccount(t *testing.T, answer func(rawCall)) (*tradelocker.TradeLockerAccount, *rawServer) {
	t.Helper()
	listener := listen(t)
	server := &rawServer{requests: map[string][]int{}}
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			go server.serve(connection, answer)
		}
	}()
	account, err := tradelocker.NewForTest(tradelocker.Options{CallTimeout: 3 * time.Second}, "dns:///"+listener.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	ok(t, err)
	t.Cleanup(func() { _ = account.Close() })
	return account, server
}

func TestATradeIsOnTheWireExactlyOnce(t *testing.T) {
	gateway := func(status string) func(rawCall) {
		return func(c rawCall) {
			c.headers(false, ":status", status, "content-type", "text/html", "location", "http://127.0.0.1:1/elsewhere")
			_ = c.WriteData(c.stream, true, []byte("gateway"))
		}
	}
	for what, answer := range map[string]func(rawCall){
		"a refused stream":  func(c rawCall) { _ = c.WriteRSTStream(c.stream, http2.ErrCodeRefusedStream) },
		"a reset stream":    func(c rawCall) { _ = c.WriteRSTStream(c.stream, http2.ErrCodeCancel) },
		"an internal reset": func(c rawCall) { _ = c.WriteRSTStream(c.stream, http2.ErrCodeInternal) },
		"a calm down reset": func(c rawCall) { _ = c.WriteRSTStream(c.stream, http2.ErrCodeEnhanceYourCalm) },
		"a security reset":  func(c rawCall) { _ = c.WriteRSTStream(c.stream, http2.ErrCodeInadequateSecurity) },
		"a calm down GOAWAY": func(c rawCall) {
			_ = c.WriteGoAway(c.stream, http2.ErrCodeEnhanceYourCalm, []byte("too_many_pings"))
			_ = c.connection.Close()
		},
		"a page that says no":           gateway("403"),
		"a page that asks to sign in":   gateway("401"),
		"a page that is not found":      gateway("404"),
		"a redirect":                    gateway("307"),
		"a redirect to somewhere else":  gateway("302"),
		"a refusal only in the headers": func(c rawCall) { c.headers(true, ":status", "403", "content-type", "text/html") },
		"an answer packed unreadably": func(c rawCall) {
			c.headers(false, ":status", "200", "content-type", "application/grpc", "grpc-encoding", "unknown")
			_ = c.WriteData(c.stream, false, []byte{1, 0, 0, 0, 1, 7})
			c.headers(true, "grpc-status", "0")
		},
		"a dropped connection": func(c rawCall) { _ = c.connection.Close() },
		"a GOAWAY": func(c rawCall) {
			_ = c.WriteGoAway(0, http2.ErrCodeNo, nil)
			_ = c.connection.Close()
		},
		"a GOAWAY on an open connection": func(c rawCall) { _ = c.WriteGoAway(0, http2.ErrCodeNo, nil) },
		"a gateway error page":           gateway("502"),
		"a gateway timeout":              gateway("504"),
		"a page instead of an answer":    gateway("200"),
		"an OK without an answer": func(c rawCall) {
			c.headers(false, ":status", "200", "content-type", "application/grpc")
			c.headers(true, "grpc-status", "0")
		},
		"an OK in the first headers": func(c rawCall) {
			c.headers(true, ":status", "200", "content-type", "application/grpc", "grpc-status", "0")
		},
		"an OK with an empty answer": func(c rawCall) {
			c.headers(false, ":status", "200", "content-type", "application/grpc")
			_ = c.WriteData(c.stream, false, []byte{0, 0, 0, 0, 0})
			c.headers(true, "grpc-status", "0")
		},
		"an answer nobody can read": func(c rawCall) {
			c.headers(false, ":status", "200", "content-type", "application/grpc")
			_ = c.WriteData(c.stream, false, []byte{0, 0, 0, 0, 3, 0xff, 0xff, 0xff})
			c.headers(true, "grpc-status", "0")
		},
	} {
		t.Run(what, func(t *testing.T) {
			t.Parallel()
			account, server := rawAccount(t, answer)
			for _, name := range tradeNames {
				command, err := trades(account)[name](t.Context())
				same(t, name, lostTrade(t, command, err).Operation)
				time.Sleep(60 * time.Millisecond)
			}
			server.mu.Lock()
			defer server.mu.Unlock()
			same(t, len(tradeNames), len(server.requests))
			for path, sizes := range server.requests {
				same(t, 1, len(sizes), path, "reached the server")
				same(t, true, sizes[0] > 5, "the whole request was received")
			}
		})
	}
}
