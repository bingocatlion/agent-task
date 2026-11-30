package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"mantis.local/mantis/hub"
)

const defaultAddr = "127.0.0.1:7420"
const defaultDB = "mantis.db"

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		slog.Error("mantis-hub", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: mantis-hub init | serve | project | agent | import | review | sync | dispatch")
	}
	switch args[0] {
	case "init":
		return initialize(ctx, args[1:])
	case "serve":
		return serve(ctx, args[1:])
	case "dispatch":
		return dispatchCommand(ctx, args[1:])
	case "stdio":
		return stdioProxy(ctx, args[1:])
	default:
		return command(ctx, args[0], args[1:])
	}
}

func initialize(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("init", flag.ContinueOnError)
	db := flags.String("db", defaultDB, "SQLite database file")
	if err := flags.Parse(args); err != nil {
		return err
	}
	store, err := hub.Open(*db, hub.Options{})
	if err != nil {
		return err
	}
	defer store.Close()
	return store.Init(ctx)
}

func serve(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	db := flags.String("db", defaultDB, "SQLite database file")
	addr := flags.String("listen", defaultAddr, "Listen address")
	lease := flags.Duration("lease", hub.DefaultLease, "Task lease duration")
	reap := flags.Duration("reap-interval", 30*time.Second, "Expired lease scan interval")
	cert := flags.String("tls-cert", "", "TLS certificate for network access")
	key := flags.String("tls-key", "", "TLS private key for network access")
	web := flags.String("web-dir", "", "Optional Mantis Web build directory")
	announce := flags.Bool("print-address", false, "Print the bound address to stdout")
	parent := flags.Bool("parent-stdin", false, "Stop when the desktop parent closes stdin")
	if err := flags.Parse(args); err != nil {
		return err
	}
	host, _, err := net.SplitHostPort(*addr)
	if err != nil {
		return err
	}
	ip := net.ParseIP(host)
	if (ip == nil || !ip.IsLoopback()) && (*cert == "" || *key == "") {
		return errors.New("non-loopback listeners require -tls-cert and -tls-key")
	}
	if (*cert == "") != (*key == "") || *reap <= 0 {
		return errors.New("supply both TLS paths and a positive reap interval")
	}
	store, err := hub.Open(*db, hub.Options{Lease: *lease})
	if err != nil {
		return err
	}
	defer store.Close()
	if err := store.Ready(ctx); err != nil {
		return err
	}
	handler, err := hub.NewHandler(store, os.Getenv("MANTIS_OWNER_TOKEN"))
	if err != nil {
		return err
	}
	if *web != "" {
		handler, err = serveWeb(handler, *web)
		if err != nil {
			return err
		}
	}
	if *parent {
		watched, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() {
			_, _ = io.Copy(io.Discard, os.Stdin)
			cancel()
		}()
		ctx = watched
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 60 * time.Second, IdleTimeout: 60 * time.Second}
	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	defer listener.Close()
	if *announce {
		if _, err := fmt.Fprintln(os.Stdout, listener.Addr().String()); err != nil {
			return err
		}
	}
	slog.Info("Hub listening", "address", listener.Addr().String(), "tls", *cert != "")
	finished := make(chan error, 1)
	go func() {
		if *cert != "" {
			finished <- server.ServeTLS(listener, *cert, *key)
			return
		}
		finished <- server.Serve(listener)
	}()
	ticker := time.NewTicker(*reap)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			return server.Shutdown(shutdown)
		case err := <-finished:
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return fmt.Errorf("serve: %w", err)
		case <-ticker.C:
			count, err := store.Reap(ctx)
			if err != nil {
				slog.Error("lease reaper failed", "error", err)
			} else if count > 0 {
				slog.Info("released expired Hub leases", "count", count)
			}
		}
	}
}

func serveWeb(api http.Handler, dir string) (http.Handler, error) {
	index := filepath.Join(dir, "index.html")
	info, err := os.Stat(index)
	if err != nil || !info.Mode().IsRegular() {
		return nil, errors.New("-web-dir must contain the built Mantis Web index.html")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		http.ServeFile(w, r, index)
	})
	mux.Handle("GET /assets/", http.StripPrefix("/assets/", http.FileServer(http.Dir(filepath.Join(dir, "assets")))))
	mux.Handle("/", api)
	return mux, nil
}
