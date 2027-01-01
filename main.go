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
	if with.database != "" {
		store, err := openPostgres(ctx, with.database)
		if err != nil {
			return fmt.Errorf("the database does not work: %w", err)
		}
		defer store.Close()
		with.Store = store
	}
	app, err := newApp(ctx, with.Config)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", net.JoinHostPort(with.host, with.port))
	if err != nil {
		return err
	}
	// No access log: an address of a sign-in has a code in it.
	fmt.Printf("The server listens on http://%s:%s\n", with.host, with.port)
	server := &http.Server{Handler: app, ReadHeaderTimeout: 10 * time.Second}
	stopped := make(chan error, 1)
	go func() {
		<-ctx.Done()
		// The calls that are under way get their answer first.
		wait, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		err := server.Shutdown(wait)
		// Your own code stops too, so that another process can go on with it at once.
		ended := make(chan struct{})
		go func() { app.Wait(); close(ended) }()
		select {
		case <-ended:
		case <-wait.Done():
		}
		stopped <- err
	}()
	if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		return err
	}

	return <-stopped
}
