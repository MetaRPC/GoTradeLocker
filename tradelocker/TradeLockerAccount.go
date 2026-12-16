// Package tradelocker is the Go client of the MetaRPC TradeLocker API.
//
// It has three layers: TradeLockerAccount (one method per API call), TradeLockerService (plain values and symbol names) and
// TradeLockerSugar (one-line trading).
//
// Money, prices and quantities are decimal text ("1.10001"). Quantities are units, not lots. Empty text means
// "not available", never zero.
//
// # Try a local example
//
// Run the examples for [Dec] and [Text] without opening a connection.
// See the [decimal guide] in 16 languages for the difference between
// accepted replies and valid request strings.
//
// This service currently supports demo accounts only. Check [terminal costs]
// before connecting. Disconnect the terminal explicitly when finished.
//
// [decimal guide]: https://github.com/MetaRPC/MetaRPC/tree/main/go-decimals
// [terminal costs]: https://mrpc.pro/tools/terminal-cost?lang=en&utm_source=pkg_go_dev&utm_medium=referral&utm_campaign=go_examples&utm_content=tradelocker
package tradelocker

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"maps"
	"net"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/MetaRPC/GoTradeLocker/package"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// DefaultServer is the production gRPC endpoint.
const DefaultServer = "tl.mrpc.pro:443"

const (
	readTries       = 3
	maxMessageBytes = 100 << 20
)

var (
	guidPattern   = regexp.MustCompile(`^[0-9a-fA-F]{8}-?(?:[0-9a-fA-F]{4}-?){3}[0-9a-fA-F]{12}$`)
	serverPattern = regexp.MustCompile(`^(?:[A-Za-z0-9_.-]+|\[[0-9A-Fa-f:.]+\])(?::[0-9]{1,5})?$`)
	portPattern   = regexp.MustCompile(`:[0-9]+$`)
	keyPattern    = regexp.MustCompile(`^[ -~]+$`)
)

// Options are the settings of NewTradeLockerAccount. The zero value is fine.
type Options struct {
	// APIKey is your MetaRPC key. Blank means the environment variable MRPC_API_KEY, else TRIAL.
	APIKey string `json:"-"`
	// GRPCServer is host:port, over TLS. Blank means DefaultServer.
	// http://127.0.0.1:port (or localhost, or [::1]) means no TLS, for a test server on this computer. Any other plain http address is refused.
	GRPCServer string
	// ID is a GUID of your own, to keep the same connection id on every run. Usually blank: the SDK then makes one for every Connect.
	// With the key TRIAL the service chooses the id.
	ID string `json:"-"`
	// CallTimeout is the time limit of one ordinary call, at most one hour. Zero means 30 seconds. Streams have no limit.
	CallTimeout time.Duration
}

// String hides the key and the id, so that a log line never holds them.
func (o Options) String() string {
	return fmt.Sprintf("Options{GRPCServer:%q CallTimeout:%v, the rest is hidden}", o.GRPCServer, o.CallTimeout)
}

// GoString is String, for %#v.
func (o Options) GoString() string { return o.String() }

// LogValue is String, for log/slog.
func (o Options) LogValue() slog.Value { return slog.StringValue(o.String()) }

// TradeLockerAccount is one TradeLocker sign-in on the MetaRPC cloud. It is safe for use by several goroutines.
//
// An open connection is billed until Disconnect, and the first hour is the minimum. Closing the program does not stop it.
//
// Reads are tried up to three times when the service is briefly unavailable.
// Trading calls are sent exactly once (see TradeOutcomeUnknownError).
//
// A call, a stream or a helper uses the connection that was current when it started, to its end. A later Connect does not move it.
type TradeLockerAccount struct {
	apiKey  string
	server  string
	ownID   string // the id the user gave, if any
	timeout time.Duration
	conn    *grpc.ClientConn
	closed  chan struct{}
	close   sync.Once
	silence time.Duration // a stream without an event for this long is opened again

	mu       sync.RWMutex
	id       string
	grantID  string
	accounts []*pb.ProviderAccount
	open     []string          // connections that are, or may be, open
	again    map[string]string // the id of a Connect that lost its answer, to repeat it with
	known    map[string]string // connection id -> the account it was opened for
	lists    map[string]int    // counts every Connect and Disconnect of an id: symbol lists before it are old
	lives    map[string]int    // counts when an id stops being the same connection: streams and helpers before it must end
	moving   map[string]int    // ids with a Connect to another account on its way: nothing older may be sent on them
	ended    map[string]bool   // ids that were disconnected
	unclear  map[string]bool   // ids whose Connect ended unclearly: the service may still open them

	connecting map[*connecting]bool // every Connect that is on its way

	sent     memory[sentKey, bool]       // whether the trade is a resting order
	sentOn   memory[tradeName, []string] // the connections a trade was sent on
	commands memory[*pb.Command, string] // the connection of a command this object returned

	auth         pb.AuthenticationClient
	connection   pb.ConnectionClient
	account      pb.AccountHelperClient
	market       pb.MarketInfoClient
	trading      pb.TradingHelperClient
	history      pb.QuoteHistoryClient
	streams      pb.SubscriptionServiceClient
	capabilities pb.CapabilitiesClient
	noID         *pb.Empty // the request of a call that says nothing about a connection
}

// NewTradeLockerAccount creates the client. It makes no network call. Call Close when you are done.
func NewTradeLockerAccount(options Options) (*TradeLockerAccount, error) {
	server, secure, err := parseServer(options.GRPCServer)
	if err != nil {
		return nil, err
	}
	transport := insecure.NewCredentials()
	if secure {
		transport = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	}
	return newAccount(options, "dns:///"+server, grpc.WithTransportCredentials(transport))
}

func newAccount(options Options, target string, dial ...grpc.DialOption) (*TradeLockerAccount, error) {
	server, _, err := parseServer(options.GRPCServer)
	if err != nil {
		return nil, err
	}
	key, err := resolveKey(options.APIKey, os.Getenv("MRPC_API_KEY"))
	if err != nil {
		return nil, err
	}
	if options.ID != "" && !guidPattern.MatchString(options.ID) {
		return nil, invalid("the connection id must be a GUID")
	}
	options.ID = canonical(options.ID)
	if options.CallTimeout < 0 || options.CallTimeout > time.Hour {
		return nil, invalid("CallTimeout must be between 0 and one hour")
	}
	if options.CallTimeout == 0 {
		options.CallTimeout = 30 * time.Second
	}
	// gRPC must not send anything a second time on its own. Only read() below repeats a call, and it only handles reads.
	// The last option also turns off the "transparent" retry, which WithDisableRetry leaves on.
	// The keepalive notices a link that is dead but still looks open.
	conn, err := grpc.NewClient(target, append(dial,
		grpc.WithDisableRetry(),
		grpc.WithDisableServiceConfig(),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 250 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 10 * time.Second},
			MinConnectTimeout: 10 * time.Second,
		}),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 20 * time.Second, Timeout: 10 * time.Second}),
		grpc.WithStatsHandler(answers{}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMessageBytes), grpc.MaxRetryRPCBufferSize(0)),
	)...)
	if err != nil {
		return nil, invalid("%v", err)
	}
	return &TradeLockerAccount{
		apiKey:       key,
		server:       server,
		ownID:        options.ID,
		id:           options.ID,
		timeout:      options.CallTimeout,
		conn:         conn,
		closed:       make(chan struct{}),
		silence:      45 * time.Second,
		again:        map[string]string{},
		known:        map[string]string{},
		lists:        map[string]int{},
		lives:        map[string]int{},
		moving:       map[string]int{},
		ended:        map[string]bool{},
		unclear:      map[string]bool{},
		connecting:   map[*connecting]bool{},
		auth:         pb.NewAuthenticationClient(conn),
		connection:   pb.NewConnectionClient(conn),
		account:      pb.NewAccountHelperClient(conn),
		market:       pb.NewMarketInfoClient(conn),
		trading:      pb.NewTradingHelperClient(conn),
		history:      pb.NewQuoteHistoryClient(conn),
		streams:      pb.NewSubscriptionServiceClient(conn),
		capabilities: pb.NewCapabilitiesClient(conn),
		noID:         &pb.Empty{},
	}, nil
}

// Close closes the network channel and ends the streams. It does NOT disconnect the account: call Disconnect or DisconnectAll before,
// else the connection stays open and is billed.
func (a *TradeLockerAccount) Close() error {
	a.close.Do(func() {
		close(a.closed)
		a.mu.RLock()
		busy := len(a.connecting) > 0
		a.mu.RUnlock()
		if busy { // a Connect that was sent is not cancelled
			go func() {
				a.waitForConnects("")
				_ = a.conn.Close()
			}()
			return
		}
		_ = a.conn.Close()
	})
	return nil
}

// APIKey is the MetaRPC key in use.
func (a *TradeLockerAccount) APIKey() string { return a.apiKey }

// GRPCServer is the endpoint in use, host:port.
func (a *TradeLockerAccount) GRPCServer() string { return a.server }

// IsTrial says whether the key is TRIAL: about 15 minutes, 3 connections per sign-in, connection ids chosen by the service.
// Never trade unattended with it.
func (a *TradeLockerAccount) IsTrial() bool { return strings.EqualFold(a.apiKey, "TRIAL") }

// ID is the current connection id. Connect sets it. Keep it private.
func (a *TradeLockerAccount) ID() string {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.id
}

// ConnectionIDs are the connections this object opened and did not disconnect, oldest first. Connecting again does not close the
// earlier connection, and each open connection is billed. A connection whose Connect lost its answer is here too: it may be open.
func (a *TradeLockerAccount) ConnectionIDs() []string {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return slices.Clone(a.open)
}

// OnConnection makes every call with the returned context use the given connection of this account, whatever Connect does later.
// When that connection is disconnected, or its id is used for another account, such calls end with the code CONNECTION_CLOSED.
func (a *TradeLockerAccount) OnConnection(ctx context.Context, connectionID string) context.Context {
	connectionID = canonical(connectionID)
	a.mu.RLock()
	defer a.mu.RUnlock()
	return context.WithValue(ctx, pinKey{a}, &pin{id: connectionID, life: a.lives[connectionID]})
}

type pinKey struct{ account *TradeLockerAccount }

// pin is the connection a call must use. A context holds a pointer to it, so that printing the context does not show it.
type pin struct {
	id   string
	life int // lives[id] when it was pinned
	any  bool
}

// on is OnConnection for the calls that are right for every connection with this id.
func (a *TradeLockerAccount) on(ctx context.Context, connectionID string) context.Context {
	return context.WithValue(ctx, pinKey{a}, &pin{id: canonical(connectionID), any: true})
}

func (a *TradeLockerAccount) pinned(ctx context.Context) (string, bool) {
	if found, pinned := ctx.Value(pinKey{a}).(*pin); pinned {
		return found.id, true
	}
	return "", false
}

// connectionOf is the connection a call with this context uses.
func (a *TradeLockerAccount) connectionOf(ctx context.Context) string {
	if id, pinned := a.pinned(ctx); pinned {
		return id
	}
	return a.ID()
}

// pin fixes the connection for all steps of a helper.
func (a *TradeLockerAccount) pin(ctx context.Context) context.Context {
	if _, pinned := a.pinned(ctx); pinned {
		return ctx
	}
	return a.OnConnection(ctx, a.ID())
}

// listOf counts how often the symbols of a connection may have changed.
func (a *TradeLockerAccount) listOf(connectionID string) int {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.lists[connectionID]
}

// GrantID is the grant from the last sign-in. Keep it private.
func (a *TradeLockerAccount) GrantID() string {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.grantID
}

// Accounts are the broker accounts the last sign-in returned. Let the user choose one.
func (a *TradeLockerAccount) Accounts() []*pb.ProviderAccount {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return append([]*pb.ProviderAccount(nil), a.accounts...)
}

// String shows the endpoint only, so that a log line never holds the key or the connection id.
func (a *TradeLockerAccount) String() string { return "TradeLockerAccount(" + a.server + ")" }

// GoString is String, for %#v.
func (a *TradeLockerAccount) GoString() string { return a.String() }

func (a *TradeLockerAccount) signedIn(grantID string, accounts []*pb.ProviderAccount) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.grantID, a.accounts = grantID, accounts
}

// ---------------------------------------------------------------- sign-in

// AuthenticateWithPassword signs in with the TradeLocker e-mail, password and broker server. The password is sent once and not kept.
func (a *TradeLockerAccount) AuthenticateWithPassword(ctx context.Context, email, password, server string) (*pb.AuthenticationReply, error) {
	return a.Authenticate(ctx, &pb.AuthenticationRequest{Email: email, Password: password, Server: server})
}

// Authenticate is the raw sign-in call. It fills GrantID and Accounts. Not retried.
func (a *TradeLockerAccount) Authenticate(ctx context.Context, request *pb.AuthenticationRequest) (*pb.AuthenticationReply, error) {
	if request == nil {
		return nil, invalid("the request is nil")
	}
	reply, err := once(a.on(ctx, ""), a, "", a.auth.Authenticate, request)
	if err != nil {
		return nil, err
	}
	a.signedIn(reply.GetGrantId(), reply.GetAccounts())
	return reply, nil
}

// Connect opens one account of the last sign-in. It fills ID. Not retried by the SDK.
//
// The connection is billed until Disconnect. An earlier connection of this object stays open too: see ConnectionIDs.
// When the answer was lost, call Connect again for the same account: it repeats the same connection id, so no second one is opened.
//
// When ctx ends, Connect returns, but the call itself goes on in the background for at most CallTimeout: the service may open the
// connection all the same. Disconnect and DisconnectAll wait for it. The id is in ConnectionIDs and in the error.
func (a *TradeLockerAccount) Connect(ctx context.Context, accountID string) (*pb.ConnectionData, error) {
	return a.ConnectWithGrant(ctx, accountID, a.GrantID())
}

// ConnectWithGrant is Connect with a grant from an earlier run. It fills ID and GrantID.
func (a *TradeLockerAccount) ConnectWithGrant(ctx context.Context, accountID, grantID string) (*pb.ConnectionData, error) {
	if accountID == "" {
		return nil, invalid("the account id is empty")
	}
	ctx = a.on(ctx, "")
	if err := a.ready(ctx); err != nil {
		return nil, err
	}
	// The id of the caller, else one made for this Connect. Never the id of an earlier connection.
	c := &connecting{account: accountID, grant: grantID, again: grantID + "\n" + accountID, id: a.ownID, done: make(chan struct{})}
	a.mu.Lock()
	if c.id == "" {
		if c.id, c.repeat = a.again[c.again]; !c.repeat {
			c.id = newGUID()
		}
		delete(a.again, c.again)
	}
	c.wasOpen = slices.Contains(a.open, c.id)
	// The service moves an id to another account before its answer arrives, and the answer can be lost. So what was started on the old
	// account must stop now.
	if before, known := a.known[c.id]; known && before != accountID {
		c.moving = true
		a.moving[c.id]++
	}
	a.connecting[c] = true
	a.mu.Unlock()
	// A Connect that was sent runs to its end, also when the caller stops: the service may open the connection all the same, and a
	// Disconnect must not overtake it. Its own time limit still counts.
	go a.runConnect(context.WithoutCancel(ctx), c)
	var stop error
	select {
	case <-c.done:
		return c.data, c.err
	case <-ctx.Done():
		stop = stopped(ctx)
	case <-a.closed:
		stop = ErrClosed
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	select {
	case <-c.done: // it ended in the same moment
		return c.data, c.err
	default:
	}
	c.left = true
	a.mayBeOpen(c)
	return nil, ofConnect(stop, c.id)
}

// connecting is a Connect that is on its way.
type connecting struct {
	id, account, grant, again string
	repeat, wasOpen, moving   bool
	left                      bool // the caller stopped waiting
	done                      chan struct{}
	data                      *pb.ConnectionData
	err                       error
}

func ofConnect(err error, id string) error {
	failure := *err.(*APIError)
	if err == ErrClosed {
		failure.Cause = ErrClosed
	}
	failure.ConnectionID = id
	return &failure
}

// mayBeOpen notes that nobody knows whether a Connect opened its connection. It needs the lock.
func (a *TradeLockerAccount) mayBeOpen(c *connecting) {
	if a.ownID == "" {
		a.again[c.again] = c.id
	}
	a.remember(c.id)
	a.unclear[c.id] = true
}

func (a *TradeLockerAccount) runConnect(ctx context.Context, c *connecting) {
	answer := new(answer)
	reply, err := once(context.WithValue(ctx, answerKey{}, answer), a, c.id, a.connection.Connect, &pb.ConnectRequest{GrantId: c.grant, AccountId: c.account})
	if err == nil && reply.GetData().GetId() == "" {
		err = emptyReply("Connect")
	}
	if err == nil {
		reply.Data.Id = canonical(reply.GetData().GetId())
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	defer close(c.done)
	delete(a.connecting, c)
	if c.moving {
		if a.moving[c.id]--; a.moving[c.id] == 0 {
			delete(a.moving, c.id)
		}
	}
	if err != nil {
		c.err = ofConnect(err, c.id)
		failure := err.(*APIError)
		unclear := outcomeUnknown(failure.StatusCode) || !answer.fromServer(failure.Message)
		switch {
		case unclear:
			a.mayBeOpen(c)
			a.lists[c.id]++
			if c.moving { // nobody knows which account the id belongs to now
				a.lives[c.id]++
				a.known[c.id] = ""
			} else {
				a.known[c.id] = c.account
			}
		case c.repeat: // a refusal is about this call only; it does not prove that an earlier one with this id opened nothing
			a.mayBeOpen(c)
		case !c.wasOpen: // refused, and this call made the id
			a.forget(c.id)
		case c.left: // refused, and the connection was open before
			delete(a.unclear, c.id)
		}
		return
	}
	c.data = reply.GetData()
	if c.data.GetId() != c.id {
		a.forget(c.id) // a trial: the service chose the id
	}
	a.remember(c.data.GetId())
	delete(a.unclear, c.data.GetId())
	a.lists[c.data.GetId()]++
	a.belongs(c.data.GetId(), c.account)
	if !c.left { // a caller who stopped was told that it is not connected
		a.id, a.grantID = c.data.GetId(), c.grant
	}
}

// waitForConnects waits until no Connect with this id is on its way; "" means any id. It says whether that is so.
func (a *TradeLockerAccount) waitForConnects(id string) bool {
	limit := time.NewTimer(connectLimit)
	defer limit.Stop()
	for {
		var found *connecting
		a.mu.RLock()
		for c := range a.connecting {
			if id == "" || c.id == id {
				found = c
			}
		}
		a.mu.RUnlock()
		if found == nil {
			return true
		}
		select {
		case <-found.done:
		case <-limit.C:
			return false
		}
	}
}

// belongs notes the account of an id. It needs the lock.
func (a *TradeLockerAccount) belongs(id, accountID string) {
	if before, known := a.known[id]; known && before != accountID {
		a.lives[id]++
		a.lists[id]++
	}
	a.known[id] = accountID
	a.remember(id)
}

// remember and forget need the lock.
func (a *TradeLockerAccount) remember(id string) {
	delete(a.ended, id)
	if !slices.Contains(a.open, id) {
		a.open = append(a.open, id)
	}
}

func (a *TradeLockerAccount) forget(id string) {
	a.open = slices.DeleteFunc(a.open, func(open string) bool { return open == id })
	delete(a.unclear, id)
	maps.DeleteFunc(a.again, func(_, again string) bool { return again == id })
}

// ConnectByToken checks the connection named by ID without opening a new one.
func (a *TradeLockerAccount) ConnectByToken(ctx context.Context) (*pb.ConnectionReply, error) {
	ctx = a.pin(ctx)
	reply, err := read(ctx, a, a.connection.ConnectByToken, &pb.Empty{})
	if err == nil && reply.GetData() == nil {
		return nil, emptyReply("ConnectByToken")
	}
	if err == nil {
		a.alive(a.connectionOf(ctx), reply.GetData().GetAccountId())
	}
	return reply, err
}

// alive notes that a connection is open, so that DisconnectAll closes it: for example one from an earlier run of the program.
func (a *TradeLockerAccount) alive(id, accountID string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.unclear, id)
	if id != "" && accountID != "" {
		a.belongs(id, accountID)
	} else if id != "" {
		a.remember(id)
	}
}

// Reconnect repairs the broker link of the connection. force rebuilds it even when it is alive. Nothing is sent to the market. Not retried.
func (a *TradeLockerAccount) Reconnect(ctx context.Context, force bool) (*pb.ReconnectReply, error) {
	request := &pb.ReconnectRequest{}
	if force {
		request.ForceReconnection = proto.Bool(true)
	}
	ctx = a.pin(ctx)
	reply, err := once(ctx, a, a.connectionOf(ctx), a.connection.Reconnect, request)
	if err == nil {
		a.alive(a.connectionOf(ctx), reply.GetData().GetAccountId())
	}
	return reply, err
}

// Disconnect closes the current connection and so ends its billing. Open positions and orders stay at the broker. Not retried.
// It works for up to 10 seconds also when ctx has already ended, so that a stopped program can still disconnect. It first waits for a
// Connect of this connection that is on its way. After a Connect that ended unclearly, "not found" counts as closed only after the
// service has said so for 5 seconds.
func (a *TradeLockerAccount) Disconnect(ctx context.Context) error {
	return a.DisconnectID(ctx, a.connectionOf(ctx))
}

// DisconnectID is Disconnect for the given connection.
func (a *TradeLockerAccount) DisconnectID(ctx context.Context, connectionID string) error {
	connectionID = canonical(connectionID)
	if !a.waitForConnects(connectionID) {
		return &APIError{Code: "CONNECT_IN_PROGRESS", StatusCode: codes.Unavailable, Message: "CONNECT_IN_PROGRESS: a Connect with this id is still on its way", ConnectionID: connectionID}
	}
	ctx, cancel := context.WithTimeout(a.on(context.WithoutCancel(ctx), connectionID), disconnectLimit)
	defer cancel()
	a.mu.RLock()
	unclear := a.unclear[connectionID]
	a.mu.RUnlock()
	_, err := once(ctx, a, connectionID, a.connection.Disconnect, &pb.Empty{})
	// The service may still be opening it. Asking again closes it as soon as it is there.
	for first := time.Now(); unclear && isGone(err) && time.Since(first) < goneWait; {
		if err = a.pause(ctx, 250*time.Millisecond); err == nil {
			_, err = once(ctx, a, connectionID, a.connection.Disconnect, &pb.Empty{})
		}
	}
	if err == nil || isGone(err) {
		a.mu.Lock()
		defer a.mu.Unlock()
		a.forget(connectionID)
		a.ended[connectionID] = true
		a.lists[connectionID]++
		a.lives[connectionID]++
	}
	return err
}

const (
	disconnectLimit = 10 * time.Second
	goneWait        = 5 * time.Second
	connectLimit    = time.Minute // for waiting; CallTimeout is the limit of the Connect itself
)

func isGone(err error) bool {
	var refused *APIError
	return errors.As(err, &refused) && refused.Code == "TERMINAL_INSTANCE_NOT_FOUND"
}

// DisconnectAll closes every connection in ConnectionIDs and the current one, all at the same time, and returns the ids that could not be closed: those may
// still be billed. A connection the service does not know counts as closed. Like Disconnect it works also when ctx has already ended.
func (a *TradeLockerAccount) DisconnectAll(ctx context.Context) (failed []string, err error) {
	a.waitForConnects("") // the service can choose the id, so it is known only then
	ids := a.ConnectionIDs()
	a.mu.RLock()
	if a.id != "" && !a.ended[a.id] && !slices.Contains(ids, a.id) {
		ids = append(ids, a.id) // an id of the caller: an earlier run of the program may have left it open
	}
	a.mu.RUnlock()
	failures := make([]error, len(ids))
	var all sync.WaitGroup
	for i, id := range ids {
		all.Go(func() {
			if err := a.DisconnectID(ctx, id); err != nil && !isGone(err) {
				failures[i] = err
			}
		})
	}
	all.Wait()
	for i, failure := range failures {
		if failure != nil {
			failed = append(failed, ids[i])
		}
	}
	return failed, errors.Join(failures...)
}

// ---------------------------------------------------------------- reads

// GetCapabilities says what this deployment supports. It needs no connection.
func (a *TradeLockerAccount) GetCapabilities(ctx context.Context) (*pb.CapabilitiesReply, error) {
	return read(ctx, a, a.capabilities.GetCapabilities, a.noID)
}

// AccountSummary reads balance, equity, margin and profit. A missing value means "not available", never zero.
func (a *TradeLockerAccount) AccountSummary(ctx context.Context) (*pb.AccountSummaryReply, error) {
	return read(ctx, a, a.account.AccountSummary, &pb.Empty{})
}

// OpenedOrders reads the open positions and pending orders.
func (a *TradeLockerAccount) OpenedOrders(ctx context.Context) (*pb.Snapshot, error) {
	return read(ctx, a, a.account.OpenedOrders, &pb.Empty{})
}

// History reads deals in a time range of at most 31 days. Limit is 1 to 1000; 0 means 1000. Look at HasMore.
// TradeLocker usually returns only the current session of the broker, whatever the range: look at Coverage.
func (a *TradeLockerAccount) History(ctx context.Context, request *pb.HistoryRequest) (*pb.HistoryReply, error) {
	if request == nil {
		return nil, invalid("the request is nil")
	}
	if request.GetLimit() == 0 {
		request = proto.Clone(request).(*pb.HistoryRequest)
		request.Limit = 1000
	}
	return read(ctx, a, a.account.History, request)
}

// Journal reads recent events and commands of this connection.
func (a *TradeLockerAccount) Journal(ctx context.Context) (*pb.JournalReply, error) {
	return read(ctx, a, a.account.Journal, &pb.Empty{})
}

// Symbols reads all instruments.
func (a *TradeLockerAccount) Symbols(ctx context.Context) (*pb.InstrumentsReply, error) {
	return read(ctx, a, a.market.Symbols, &pb.Empty{})
}

// SymbolInfo reads one instrument.
func (a *TradeLockerAccount) SymbolInfo(ctx context.Context, symbolID string) (*pb.Instrument, error) {
	if symbolID == "" {
		return nil, invalid("the symbol id is empty")
	}
	return read(ctx, a, a.market.SymbolInfo, &pb.SymbolRequest{SymbolId: symbolID})
}

// Quote reads the current bid and ask.
func (a *TradeLockerAccount) Quote(ctx context.Context, symbolID string) (*pb.Quote, error) {
	if symbolID == "" {
		return nil, invalid("the symbol id is empty")
	}
	return read(ctx, a, a.market.Quote, &pb.SymbolRequest{SymbolId: symbolID})
}

// RequiredMargin reads the margin an order would need.
// TradeLocker cannot tell: the answer is an APIError with the code REQUIRED_MARGIN_UNSUPPORTED.
func (a *TradeLockerAccount) RequiredMargin(ctx context.Context, request *pb.RequiredMarginRequest) (*pb.RequiredMarginReply, error) {
	if request.GetSymbolId() == "" {
		return nil, invalid("the symbol id is empty")
	}
	if err := checkDecimals(request.ProtoReflect()); err != nil {
		return nil, err
	}
	return read(ctx, a, a.market.RequiredMargin, request)
}

// Bars reads price bars in a time range of at most 31 days. Periods: M1 M5 M15 M30 H1 H4 D1 W1 MN1. Limit is 1 to 1000; 0 means 1000.
// Look at HasMore.
func (a *TradeLockerAccount) Bars(ctx context.Context, request *pb.BarsRequest) (*pb.BarsReply, error) {
	if request.GetSymbolId() == "" {
		return nil, invalid("the symbol id is empty")
	}
	if request.GetLimit() == 0 {
		request = proto.Clone(request).(*pb.BarsRequest)
		request.Limit = 1000
	}
	return read(ctx, a, a.history.Bars, request)
}

// GetCommand reads the stored state of a trading command on the current connection; with OnConnection, on another one. A command is
// known only on the connection it was sent on. TradeLockerService.WaitForResult and ResolveOutcome ask on the right one by themselves.
func (a *TradeLockerAccount) GetCommand(ctx context.Context, operation, clientRequestID string) (*pb.Command, error) {
	if operation == "" || clientRequestID == "" {
		return nil, invalid("the operation and the client request id are needed")
	}
	ctx = a.pin(ctx)
	command, err := read(ctx, a, a.trading.GetCommand, &pb.GetCommandRequest{Operation: operation, ClientRequestId: clientRequestID})
	a.noteCommand(command, a.connectionOf(ctx))
	return command, err
}

// ---------------------------------------------------------------- trading: sent exactly once, never replayed

// OrderSend places an order. Quantities are UNITS, not lots. Sent exactly once.
func (a *TradeLockerAccount) OrderSend(ctx context.Context, request *pb.PlaceOrderRequest) (*pb.Command, error) {
	return trade(ctx, a, "OrderSend", a.trading.OrderSend, request)
}

// OrderCancel cancels a pending order. Sent exactly once.
func (a *TradeLockerAccount) OrderCancel(ctx context.Context, request *pb.CancelOrderRequest) (*pb.Command, error) {
	return trade(ctx, a, "OrderCancel", a.trading.OrderCancel, request)
}

// OrderModify changes a pending order. Sent exactly once.
func (a *TradeLockerAccount) OrderModify(ctx context.Context, request *pb.ModifyOrderRequest) (*pb.Command, error) {
	return trade(ctx, a, "OrderModify", a.trading.OrderModify, request)
}

// PositionClose closes the given quantity of a position. The quantity is needed; TradeLockerSugar.Close reads it for you. Sent exactly once.
func (a *TradeLockerAccount) PositionClose(ctx context.Context, request *pb.ClosePositionRequest) (*pb.Command, error) {
	return trade(ctx, a, "PositionClose", a.trading.PositionClose, request)
}

// PositionModify changes the stop loss or take profit of a position. Sent exactly once.
func (a *TradeLockerAccount) PositionModify(ctx context.Context, request *pb.ModifyPositionRequest) (*pb.Command, error) {
	return trade(ctx, a, "PositionModify", a.trading.PositionModify, request)
}

// ---------------------------------------------------------------- streams

// OnQuotes streams live quotes of 1 to 20 symbol ids.
//
//	for event, err := range account.OnQuotes(ctx, []string{symbol.Id}) {
//		if err != nil {
//			return err
//		}
//		...
//	}
//
// Leaving the loop closes the stream, and so does the end of the context: the loop then ends without an error.
//
// When the loop body is slow, older events are left out: you get the newest price of each symbol (OnTrade and OnAccount: the newest list).
//
// The stream opens again by itself, on the same connection, when the service is briefly unavailable or busy, ends the stream (it does so
// on every update), or sends nothing for 45 seconds. Event sequence numbers then start again, and onReconnect (when given) is called
// first, in the goroutine of the loop. A panic in onReconnect is swallowed. Any other error is the last value.
func (a *TradeLockerAccount) OnQuotes(ctx context.Context, symbolIDs []string, onReconnect ...func(Reconnect)) iter.Seq2[*pb.StreamEvent, error] {
	request := &pb.SubscribeRequest{SymbolIds: append([]string(nil), symbolIDs...)}
	if len(symbolIDs) < 1 || len(symbolIDs) > 20 || slices.Contains(symbolIDs, "") {
		return func(yield func(*pb.StreamEvent, error) bool) {
			yield(nil, invalid("subscribe to 1 to 20 symbol ids, none of them empty"))
		}
	}
	return a.stream(ctx, "OnQuotes", func(ctx context.Context) (grpc.ServerStreamingClient[pb.StreamEvent], error) {
		return a.streams.OnQuotes(ctx, request)
	}, onReconnect)
}

// OnTrade streams positions and orders. Every event is the full list, and it is repeated even when nothing changed.
// It reconnects like OnQuotes.
func (a *TradeLockerAccount) OnTrade(ctx context.Context, onReconnect ...func(Reconnect)) iter.Seq2[*pb.StreamEvent, error] {
	return a.stream(ctx, "OnTrade", func(ctx context.Context) (grpc.ServerStreamingClient[pb.StreamEvent], error) {
		return a.streams.OnTrade(ctx, &pb.Empty{})
	}, onReconnect)
}

// OnAccount streams account figures, at least once a second. It reconnects like OnQuotes.
func (a *TradeLockerAccount) OnAccount(ctx context.Context, onReconnect ...func(Reconnect)) iter.Seq2[*pb.StreamEvent, error] {
	return a.stream(ctx, "OnAccount", func(ctx context.Context) (grpc.ServerStreamingClient[pb.StreamEvent], error) {
		return a.streams.OnAccount(ctx, &pb.Empty{})
	}, onReconnect)
}

// ---------------------------------------------------------------- plumbing

// headers adds the key and the connection id, replacing any the caller's context may hold.
func (a *TradeLockerAccount) headers(ctx context.Context, id string) context.Context {
	md, _ := metadata.FromOutgoingContext(ctx)
	md = md.Copy()
	if md == nil {
		md = metadata.MD{}
	}
	md.Set("apikey", a.apiKey)
	md.Delete("id")
	if id != "" {
		md.Set("id", id)
		a.used(id)
	}
	return metadata.NewOutgoingContext(ctx, md)
}

// used notes that something is sent with the id of the caller: a connection from an earlier run of the program may be open and billed.
func (a *TradeLockerAccount) used(id string) {
	if id != a.ownID {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.ended[id] {
		a.remember(id)
	}
}

// answered notes that the service knows the id, also one that was disconnected before: somebody has connected it again.
func (a *TradeLockerAccount) answered(id string) {
	if id == "" || id != a.ownID {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.ended[id] {
		a.remember(id)
	}
}

// ready says why a call cannot even start.
func (a *TradeLockerAccount) ready(ctx context.Context) error {
	select {
	case <-a.closed:
		return ErrClosed
	default:
	}
	if ctx.Err() != nil {
		return stopped(ctx)
	}
	use, pinned := ctx.Value(pinKey{a}).(*pin)
	if pinned && use.id != "" && !keyPattern.MatchString(use.id) {
		return invalid("the connection id may only hold printable ASCII characters; look for a line break at its end")
	}
	if pinned && !use.any {
		a.mu.RLock()
		defer a.mu.RUnlock()
		if a.lives[use.id] != use.life || a.moving[use.id] > 0 {
			return &APIError{Code: "CONNECTION_CLOSED", StatusCode: codes.FailedPrecondition, Message: "CONNECTION_CLOSED: the connection this was started on was disconnected, or its id is used for another account now"}
		}
	}
	return nil
}

// pause waits before a read or a stream is tried again.
func (a *TradeLockerAccount) pause(ctx context.Context, wait time.Duration) error {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	case <-a.closed:
	}
	// gRPC waits longer and longer between its own attempts to connect. Without this the next try would often fail without trying.
	a.conn.ResetConnectBackoff()
	return a.ready(ctx)
}

// unary is one call with the time limit of the account. The error is the one of gRPC.
func unary[Q, R any](ctx context.Context, a *TradeLockerAccount, id string, method func(context.Context, Q, ...grpc.CallOption) (*R, error), request Q) (*R, error) {
	ctx, cancel := context.WithTimeout(a.headers(ctx, id), a.timeout)
	defer cancel()
	return method(ctx, request)
}

func once[Q, R any](ctx context.Context, a *TradeLockerAccount, id string, method func(context.Context, Q, ...grpc.CallOption) (*R, error), request Q) (*R, error) {
	if err := a.ready(ctx); err != nil {
		return nil, err
	}
	reply, err := unary(ctx, a, id, method, request)
	if err != nil {
		return nil, fromRPC(ctx, err)
	}
	return reply, nil
}

func read[Q, R any](ctx context.Context, a *TradeLockerAccount, method func(context.Context, Q, ...grpc.CallOption) (*R, error), request Q) (*R, error) {
	if err := a.ready(ctx); err != nil {
		return nil, err
	}
	ctx = a.pin(ctx) // once, for all tries
	id := a.connectionOf(ctx)
	// The time limit is for all tries together.
	limited, cancel := context.WithTimeout(ctx, a.timeout)
	defer cancel()
	for attempt := 1; ; attempt++ {
		reply, err := unary(limited, a, id, method, request)
		if err == nil {
			if any(request) != any(a.noID) {
				a.answered(id)
			}
			return reply, nil
		}
		failure := fromRPC(ctx, err)
		if failure.StatusCode != codes.Unavailable || attempt >= readTries {
			return nil, failure
		}
		if err := a.pause(limited, time.Duration(attempt)*250*time.Millisecond); err != nil {
			if stop := a.ready(ctx); stop != nil {
				return nil, stop
			}
			return nil, failure
		}
	}
}

func trade[Q proto.Message](ctx context.Context, a *TradeLockerAccount, operation string, method func(context.Context, Q, ...grpc.CallOption) (*pb.Command, error), request Q) (*pb.Command, error) {
	id := a.connectionOf(ctx)
	copied, requestID, err := prepareTrade(request) // the caller's request is never changed
	if err == nil {
		err = a.ready(ctx)
	}
	if err != nil {
		return nil, ofTrade(err, requestID, id)
	}
	order, isOrder := any(copied).(*pb.PlaceOrderRequest)
	a.noteTrade(sentKey{tradeName{operation, requestID}, id}, isOrder && order.GetType() != "market")
	answer := new(answer)
	// From here on the request may be on its way. Whatever goes wrong, it is never sent again.
	command, err := unary(context.WithValue(ctx, answerKey{}, answer), a, id, method, copied)
	if err == nil && proto.Size(command) > 0 {
		a.answered(id)
		a.noteCommand(command, id)
		return command, nil
	}
	if err == nil {
		return nil, newTradeOutcomeUnknown(operation, requestID, id, codes.Unknown, errors.New("the answer holds no command"))
	}
	if code := status.Code(err); outcomeUnknown(code) || !answer.fromServer(status.Convert(err).Message()) {
		// Also when the caller cancelled the context: a bare "cancelled" would lose the request id of a trade that may have happened.
		return nil, newTradeOutcomeUnknown(operation, requestID, id, code, err)
	}
	return nil, ofTrade(fromRPC(ctx, err), requestID, id)
}

// tradeName names a trade, but not where it was sent: the same request id can be used on several connections.
type tradeName struct{ operation, requestID string }

type sentKey struct {
	tradeName
	connection string
}

const maxRemembered = 10_000

// memory keeps the newest values only.
type memory[K comparable, V any] struct {
	values map[K]V
	order  []K
}

func (m *memory[K, V]) put(key K, value V) {
	if m.values == nil {
		m.values = map[K]V{}
	}
	if _, known := m.values[key]; !known {
		m.order = append(m.order, key)
	}
	m.values[key] = value
	if len(m.order) > maxRemembered {
		delete(m.values, m.order[0])
		m.order = m.order[1:]
	}
}

func (a *TradeLockerAccount) noteTrade(key sentKey, resting bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.sent.put(key, resting)
	if on := a.sentOn.values[key.tradeName]; !slices.Contains(on, key.connection) {
		a.sentOn.put(key.tradeName, append(slices.Clone(on), key.connection))
	}
}

func (a *TradeLockerAccount) noteCommand(command *pb.Command, connection string) {
	if command != nil {
		a.mu.Lock()
		defer a.mu.Unlock()
		a.commands.put(command, connection)
	}
}

// whereSent says on which connection to ask for a trade, and whether it is a resting order. It never guesses.
func (a *TradeLockerAccount) whereSent(ctx context.Context, name tradeName, command *pb.Command, connection string) (string, bool, error) {
	connection = canonical(connection)
	if connection == "" {
		connection, _ = a.pinned(ctx)
	}
	a.mu.RLock()
	defer a.mu.RUnlock()
	if connection == "" {
		connection = a.commands.values[command]
	}
	if on := a.sentOn.values[name]; connection == "" && len(on) > 1 {
		return "", false, &APIError{Code: "AMBIGUOUS_REQUEST_ID", StatusCode: codes.FailedPrecondition, ClientRequestID: name.requestID,
			Message: "AMBIGUOUS_REQUEST_ID: this request id was used on several connections; say which one with OnConnection"}
	} else if connection == "" && len(on) == 1 {
		connection = on[0]
	}
	if connection == "" {
		connection = a.id
	}
	return connection, a.sent.values[sentKey{name, connection}], nil
}

// answers notes what really came from the server. A status can also be made up by the client library: after a stream reset, a GOAWAY,
// a page of a proxy or an answer without its end. Such a status says nothing about a trade.
type answers struct{}

type answerKey struct{}

type answer struct {
	trailer    atomic.Bool // the server ended the call with a gRPC status
	compressed atomic.Bool // the body may be unreadable for this client
}

func (a *answer) fromServer(message string) bool {
	return a.trailer.Load() && !a.compressed.Load() && !strings.HasPrefix(message, "grpc: ")
}

func (answers) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context   { return ctx }
func (answers) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (answers) HandleConn(context.Context, stats.ConnStats)                       {}
func (answers) HandleRPC(ctx context.Context, event stats.RPCStats) {
	noted, wanted := ctx.Value(answerKey{}).(*answer)
	if !wanted {
		return
	}
	switch e := event.(type) {
	case *stats.InTrailer:
		noted.trailer.Store(true)
	case *stats.InHeader:
		noted.compressed.Store(e.Compression != "" && e.Compression != "identity")
	}
}

// Reconnect tells why a stream is opened again.
type Reconnect struct {
	// Stream is OnQuotes, OnTrade or OnAccount.
	Stream string
	// Reason holds the code: STREAM_ENDED, STREAM_SILENT, or the one of an error.
	Reason *APIError
}

func (r Reconnect) tell(onReconnect []func(Reconnect)) {
	for _, tell := range onReconnect {
		if tell != nil {
			func() {
				defer func() { _ = recover() }() // a mistake in a callback must not end the stream
				tell(r)
			}()
		}
	}
}

// opensAgain says whether a stream may be opened again after this error.
func opensAgain(lost *APIError) bool {
	switch lost.Code {
	case StreamEnded, StreamSilent, "RATE_LIMITED", "AUTHORITY_BUSY", "ACCOUNT_RESYNCHRONIZATION_REQUIRED", "TRADE_HISTORY_OVERFLOW_RESYNCHRONIZE":
		return true
	}
	switch lost.StatusCode {
	case codes.Unavailable, codes.ResourceExhausted:
		return true
	case codes.Internal, codes.Unknown, codes.Canceled:
		return reasonOf(lost.Message) == "" // a broken link has no reason; a decision of the service has one
	}
	return false
}

func (a *TradeLockerAccount) stream(ctx context.Context, name string, open func(context.Context) (grpc.ServerStreamingClient[pb.StreamEvent], error), onReconnect []func(Reconnect)) iter.Seq2[*pb.StreamEvent, error] {
	ctx = a.pin(ctx) // a later Connect does not move the stream
	return func(yield func(*pb.StreamEvent, error) bool) {
		wait := 500 * time.Millisecond
		// over says whether the caller, Close or a Disconnect ended the stream. The caller's own end is not an error.
		over := func() bool {
			if ctx.Err() != nil {
				return true
			}
			if err := a.ready(ctx); err != nil {
				if ctx.Err() == nil {
					yield(nil, err)
				}
				return true
			}
			return false
		}
		for !over() {
			left := false
			lost := a.streamOnce(ctx, open, func(event *pb.StreamEvent) bool {
				wait = 500 * time.Millisecond
				left = !yield(event, nil)
				return !left
			})
			if left || over() {
				return
			}
			// The service can notice the time limit of the caller a moment before the caller's own clock does.
			if until, limited := ctx.Deadline(); limited && lost.StatusCode == codes.DeadlineExceeded && time.Until(until) < time.Second {
				return
			}
			if !opensAgain(lost) {
				yield(nil, lost)
				return
			}
			Reconnect{Stream: name, Reason: lost}.tell(onReconnect)
			if a.pause(ctx, wait) == nil {
				wait = min(wait*2, 10*time.Second)
			}
		}
	}
}

// over says whether a running stream must not deliver any more. A Connect that is only on its way does not end it: it may be refused.
func (a *TradeLockerAccount) over(ctx context.Context) bool {
	select {
	case <-a.closed:
		return true
	default:
	}
	use, _ := ctx.Value(pinKey{a}).(*pin)
	a.mu.RLock()
	defer a.mu.RUnlock()
	return ctx.Err() != nil || use != nil && a.lives[use.id] != use.life
}

// newest holds what the caller has not read yet. A newer event takes the place of an older one of the same kind, so a slow caller gets
// the newest list, and the newest price per symbol, and never old ones.
type newest struct {
	mu     sync.Mutex
	events map[string]*pb.StreamEvent
	order  []string
	more   chan struct{} // something is there
}

func kindOf(event *pb.StreamEvent) string {
	switch {
	case event.GetQuote() != nil:
		return "quote " + event.GetQuote().GetSymbolId()
	case event.GetSnapshot() != nil:
		return "snapshot"
	case event.GetAccount() != nil:
		return "account"
	}
	return "other " + event.GetKind()
}

func (n *newest) put(event *pb.StreamEvent) {
	n.mu.Lock()
	defer n.mu.Unlock()
	kind := kindOf(event)
	if _, waiting := n.events[kind]; !waiting {
		n.order = append(n.order, kind)
	}
	n.events[kind] = event
	select {
	case n.more <- struct{}{}:
	default:
	}
}

func (n *newest) take() *pb.StreamEvent {
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.order) == 0 {
		return nil
	}
	kind := n.order[0]
	n.order = n.order[1:]
	event := n.events[kind]
	delete(n.events, kind)
	return event
}

// streamOnce reads one subscription and says why it ended. One goroutine reads; it has ended when streamOnce returns.
func (a *TradeLockerAccount) streamOnce(ctx context.Context, open func(context.Context) (grpc.ServerStreamingClient[pb.StreamEvent], error), yield func(*pb.StreamEvent) bool) *APIError {
	reading, cancel := context.WithCancel(a.headers(ctx, a.connectionOf(ctx)))
	waiting := &newest{events: map[string]*pb.StreamEvent{}, more: make(chan struct{}, 1)}
	ended := make(chan *APIError, 1)
	go func() {
		var silent atomic.Bool
		watchdog := time.AfterFunc(a.silence, func() {
			silent.Store(true)
			cancel()
		})
		defer watchdog.Stop()
		events, err := open(reading)
		for err == nil {
			var event *pb.StreamEvent
			if event, err = events.Recv(); err == nil {
				watchdog.Reset(a.silence)
				a.answered(a.connectionOf(ctx))
				waiting.put(event)
			}
		}
		switch {
		case silent.Load():
			ended <- &APIError{Code: StreamSilent, StatusCode: codes.Unavailable, Message: StreamSilent + ": no event for a long time; subscribing again"}
		case errors.Is(err, io.EOF):
			// The service ends a stream normally on every update; the client is expected to subscribe again.
			ended <- &APIError{Code: StreamEnded, StatusCode: codes.OK, Message: StreamEnded + ": the service ended the stream; subscribing again"}
		default:
			ended <- fromRPC(ctx, err)
		}
	}()
	var lost *APIError
	defer func() {
		cancel()
		if lost == nil {
			<-ended
		}
	}()
	for {
		for event := waiting.take(); event != nil; event = waiting.take() {
			if a.over(ctx) || !yield(event) {
				return nil
			}
		}
		if lost != nil {
			return lost
		}
		select {
		case <-a.closed:
			return nil
		case <-waiting.more:
		case lost = <-ended: // what was read before comes first
		}
	}
}

// canonical is the one spelling the service has for a connection id: lower case, with dashes. Anything that is not a GUID stays as it is.
func canonical(id string) string {
	if !guidPattern.MatchString(id) {
		return id
	}
	text := strings.ToLower(strings.ReplaceAll(id, "-", ""))
	return text[:8] + "-" + text[8:12] + "-" + text[12:16] + "-" + text[16:20] + "-" + text[20:]
}

// resolveKey is the argument, else the environment, else TRIAL. A blank key never reaches the service.
func resolveKey(given, environment string) (string, error) {
	key := "TRIAL"
	for _, candidate := range []string{environment, given} {
		if trimmed := strings.TrimSpace(candidate); trimmed != "" {
			key = trimmed
		}
	}
	if !keyPattern.MatchString(key) {
		return "", invalid("the API key may only hold printable ASCII characters")
	}
	return key, nil
}

// parseServer turns the given endpoint into host:port and says whether it uses TLS.
func parseServer(given string) (server string, secure bool, err error) {
	server = strings.TrimSpace(given)
	if server == "" {
		return DefaultServer, true, nil
	}
	secure = true
	if scheme, rest, found := strings.Cut(server, "://"); found {
		server = rest
		switch strings.ToLower(scheme) {
		case "https":
		case "http":
			secure = false
		default:
			return "", false, invalid("the endpoint must look like host:port")
		}
	}
	server = strings.TrimRight(server, "/")
	if !serverPattern.MatchString(server) {
		return "", false, invalid("the endpoint must look like host:port")
	}
	if !portPattern.MatchString(server) {
		if !secure {
			server += ":80"
		} else {
			server += ":443"
		}
	}
	if host, _, err := net.SplitHostPort(server); !secure && (err != nil || !strings.EqualFold(host, "localhost") && host != "127.0.0.1" && host != "::1") {
		return "", false, invalid("without TLS only a test server on this computer is allowed: use host:port or https://host:port")
	}
	return server, secure, nil
}

func emptyReply(call string) *APIError {
	return &APIError{Code: "EMPTY_REPLY", StatusCode: codes.Unknown, Message: fmt.Sprintf("EMPTY_REPLY: %s was answered without data", call)}
}
