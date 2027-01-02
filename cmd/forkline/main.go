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
	"path/filepath"
	"syscall"

	"github.com/John41x/Forkline/internal/api"
	"github.com/John41x/Forkline/internal/blame"
	"github.com/John41x/Forkline/internal/catalog"
	"github.com/John41x/Forkline/internal/diff"
	"github.com/John41x/Forkline/internal/ingest"
	"github.com/John41x/Forkline/internal/promote"
	"github.com/John41x/Forkline/internal/quarantine"
	"github.com/John41x/Forkline/internal/store"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "listen address")
	dataDir := flag.String("data", "data", "directory for data files")
	flag.Parse()
	databaseURL := os.Getenv("FORKLINE_DATABASE_URL")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, *addr, *dataDir, databaseURL); err != nil {
		slog.Error("forkline exited", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, addr, dataDir, databaseURL string) error {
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

	files, err := store.Open(dataDir)
	if err != nil {
		return fmt.Errorf("open data directory: %w", err)
	}
	// Loads stop on the same signal as the server. Close waits for them, and as the later
	// defer it runs before the catalog closes.
	// On the data disk, as the system's temp directory may be in memory.
	tmp := filepath.Join(dataDir, "tmp")
	loader := ingest.NewLoader(ctx, cat, files, ingest.Config{SpoolDir: tmp})
	defer loader.Close()

	differ := diff.New(files, diff.Config{SpillDir: tmp})

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", addr, err)
	}
	slog.Info("listening", "addr", ln.Addr().String())
	return api.Serve(ctx, ln, api.Handler(cat, loader, quarantine.Reader{Store: files}, differ, promote.New(cat, differ), files, blame.New(cat, differ)))
}
