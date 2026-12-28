// Command forkline runs the Forkline control plane.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/John41x/Forkline/internal/api"
	"github.com/John41x/Forkline/internal/catalog"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "listen address")
	flag.Parse()
	databaseURL := os.Getenv("FORKLINE_DATABASE_URL")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, *addr, databaseURL); err != nil {
		slog.Error("forkline exited", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, addr, databaseURL string) error {
	if databaseURL == "" {
		return errors.New("FORKLINE_DATABASE_URL is not set")
	}
	if err := catalog.Migrate(ctx, databaseURL); err != nil {
		return fmt.Errorf("migrate catalog: %w", err)
	}

	cat, err := catalog.Open(ctx, databaseURL)
	if err != nil {
		return fmt.Errorf("open catalog: %w", err)
	}
	defer cat.Close()

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", addr, err)
	}
	slog.Info("listening", "addr", ln.Addr().String())
	return api.Serve(ctx, ln, api.Handler(cat))
}
