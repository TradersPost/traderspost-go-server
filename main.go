// The entry: it reads the settings and starts the server. The app itself is in app.go.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	log.SetFlags(0)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := serve(ctx, fromEnvironment(os.Args[1:])); err != nil {
		log.Fatalf("The server stopped: %v", err)
	}
}

func serve(ctx context.Context, with settings) error {
	listener, err := net.Listen("tcp", net.JoinHostPort(with.host, with.port))
	if err != nil {
		return err
	}
	// No access log: an address of a sign-in has a code in it.
	fmt.Printf("The server listens on http://%s:%s\n", with.host, with.port)
	server := &http.Server{Handler: newApp(with, newHTTPClient()), ReadHeaderTimeout: 10 * time.Second}
	stopped := make(chan error, 1)
	go func() {
		<-ctx.Done()
		// The calls that are under way get their answer first.
		wait, cancel := context.WithTimeout(context.Background(), requestTimeout)
		defer cancel()
		stopped <- server.Shutdown(wait)
	}()
	if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		return err
	}

	return <-stopped
}
