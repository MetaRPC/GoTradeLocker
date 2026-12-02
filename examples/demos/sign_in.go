// Package demos holds the examples.
package demos

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	pb "github.com/MetaRPC/GoTradeLocker/package"
	"github.com/MetaRPC/GoTradeLocker/tradelocker"
)

// WithAccount signs in, lets you choose a DEMO account, connects it, runs one example and always disconnects:
// an open connection is billed until Disconnect. It also disconnects when ctx ends (Ctrl+C in the program of the examples).
// When ctx ends with ErrHardStop the system gives little time (Windows: about 5 seconds after its window was closed), so the warning comes
// first. A program that the system ends before that can do nothing more.
//
// Settings come from environment variables:
//
//	MRPC_API_KEY                  your key from https://mrpc.pro/my (without it the key TRIAL is used: about 15 minutes)
//	MRPC_GRPC_SERVER              another endpoint; usually not set
//	TRADELOCKER_EMAIL             your TradeLocker sign-in
//	TRADELOCKER_PASSWORD
//	TRADELOCKER_SERVER            the broker server name
//	TRADELOCKER_ACCOUNT_NUMBER    the demo account to use; without it you are asked
func WithAccount(ctx context.Context, in io.Reader, out io.Writer, run func(context.Context, *tradelocker.TradeLockerAccount, io.Writer) error) (err error) {
	account, err := tradelocker.NewTradeLockerAccount(tradelocker.Options{GRPCServer: os.Getenv("MRPC_GRPC_SERVER")})
	if err != nil {
		return err
	}
	defer account.Close()
	defer func() {
		if hardStop(ctx) && len(account.ConnectionIDs()) > 0 {
			Warn(out, "WARNING: the connection may still be open and billed. Disconnecting. If this is the last line, check https://mrpc.pro/my")
		}
		// Every connection, also when something failed or ctx has ended.
		failed, problem := account.DisconnectAll(ctx)
		if len(failed) > 0 {
			Warn(out, fmt.Sprintf("WARNING: %d connection(s) may still be open and billed. Disconnect them at https://mrpc.pro/my", len(failed)))
		}
		err = errors.Join(err, problem)
	}()
	if account.IsTrial() {
		fmt.Fprintln(out, "No API key: this is a trial of about 15 minutes. Get a key at https://mrpc.pro/my")
	}
	if err := signIn(ctx, account, out); err != nil {
		return err
	}
	chosen, err := Choose(ctx, account.Accounts(), in, out)
	if err != nil {
		return err
	}
	if _, err := account.Connect(ctx, chosen.GetAccountId()); err != nil {
		return err
	}
	return run(ctx, account, out)
}

func signIn(ctx context.Context, account *tradelocker.TradeLockerAccount, out io.Writer) error {
	_ = out
	email, password, server := os.Getenv("TRADELOCKER_EMAIL"), os.Getenv("TRADELOCKER_PASSWORD"), os.Getenv("TRADELOCKER_SERVER")
	if email == "" || password == "" || server == "" {
		return errors.New("set TRADELOCKER_EMAIL, TRADELOCKER_PASSWORD and TRADELOCKER_SERVER")
	}
	_, err := account.AuthenticateWithPassword(ctx, email, password, server)
	return err
}

// ErrHardStop is the cause of a context that ended because the system is about to end the program.
var ErrHardStop = errors.New("the system is ending the program")

func hardStop(ctx context.Context) bool { return errors.Is(context.Cause(ctx), ErrHardStop) }

// Warn prints a warning. When the output is gone, for example after "| head", it goes to the error output.
func Warn(out io.Writer, text string) {
	if _, err := fmt.Fprintln(out, text); err != nil {
		fmt.Fprintln(os.Stderr, text)
	}
}

// Choose shows the accounts and returns the demo account you choose. It refuses a live account.
func Choose(ctx context.Context, accounts []*pb.ProviderAccount, in io.Reader, out io.Writer) (*pb.ProviderAccount, error) {
	if len(accounts) == 0 {
		return nil, errors.New("this sign-in has no accounts")
	}
	for _, account := range accounts {
		kind := "demo"
		if account.GetLive() {
			kind = "live"
		}
		fmt.Fprintf(out, "%s account %s %s %s\n", kind, account.GetAccountNumber(), account.GetName(), account.GetCurrency())
	}
	wanted := os.Getenv("TRADELOCKER_ACCOUNT_NUMBER")
	if wanted == "" {
		fmt.Fprint(out, "Number of the demo account to use: ")
		typed := make(chan string, 1)
		go func() {
			line, _ := bufio.NewReader(in).ReadString('\n')
			typed <- strings.TrimSpace(line)
		}()
		select {
		case wanted = <-typed:
		case <-ctx.Done(): // Ctrl+C while it waits for you
			return nil, ctx.Err()
		}
	}
	for _, account := range accounts {
		if wanted == "" || account.GetAccountNumber() != wanted {
			continue
		}
		if account.GetLive() {
			return nil, errors.New("that is a live account; the examples use demo accounts only")
		}
		return account, nil
	}
	return nil, errors.New("that is not one of the accounts above")
}
