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
		return errors.New("usage: mantis-hub codex-session | stdio | version | init | db-status | db-probe | db-mongo-freeze | db-mongo-inspect | db-mongo-stage | db-mongo-ready | db-scylla-publications | db-scylla-freeze | db-scylla-inspect | db-scylla-stage | db-scylla-cutover | db-scylla-prune-graphs | db-backup | db-restore | db-cutover | serve | project | agent | rotate | credential-renew | credential-issue | credential-list | credential-revoke | project-grant-list | project-grant-put | project-grant-revoke | revoke | enrollment | enroll | register | registrations | registration-decide | registration-claim | link-repo | sync-branches | index-graph | import | review | sync | rules-sync | rules-diff | rules-status | backup | restore | memory-sync | memory-index-rebuild | prune-memory-files | prune-knowledge | dispatch | dispatch-bind | dispatch-reconcile | dispatch-auto | notification-relay")
	}
	switch args[0] {
	case "version", "--version":
		_, err := fmt.Fprintln(os.Stdout, "Mantis Hub 0.1.0")
		return err
	case "init":
		return initialize(ctx, args[1:])
	case "db-status":
		return databaseStatus(ctx, args[1:])
	case "db-probe":
		return databaseProbe(ctx, args[1:])
	case "db-scylla-publications":
		return databasePublications(ctx, args[1:], os.Stdout, openPublicationStore)
	case "db-scylla-freeze":
		return databaseScyllaFreeze(ctx, args[1:])
	case "db-mongo-freeze":
		return databaseMongoFreeze(ctx, args[1:], os.Stdout)
	case "db-mongo-inspect":
		return inspectMongoArchive(ctx, args[1:], os.Stdout)
	case "db-mongo-return-inspect", "db-mongo-return-reserve", "db-mongo-return-stage", "db-mongo-return-authority", "db-mongo-return-reviews", "db-mongo-return-history",
		"db-mongo-return-documents", "db-mongo-return-memory", "db-mongo-return-files", "db-mongo-return-refs", "db-mongo-return-graphs", "db-mongo-return-plans", "db-mongo-return-legacy-rules", "db-mongo-return-rules", "db-mongo-return-registrations",
		"db-mongo-return-runner", "db-mongo-return-control-receipts", "db-mongo-return-task-receipts", "db-mongo-return-catalog", "db-mongo-return-ready", "db-mongo-return-seal", "db-mongo-return-activate":
		return databaseMongoReturn(ctx, args[0], args[1:], os.Stdout)
	case "db-mongo-stage":
		return databaseMongoStage(ctx, args[1:], os.Stdout)
	case "db-mongo-ready", "db-mongo-seal", "db-mongo-activate":
		return databaseMongoTransfer(ctx, args[0], args[1:], os.Stdout)
	case "db-scylla-inspect":
		return inspectScyllaArchive(ctx, args[1:], os.Stdout)
	case "db-scylla-stage":
		return databaseScyllaStage(ctx, args[1:], os.Stdout)
	case "db-scylla-cutover":
		return databaseScyllaCutover(ctx, args[1:], os.Stdout)
	case "db-scylla-prune-graphs":
		return databaseScyllaPruneGraphs(ctx, args[1:], os.Stdout)
	case "db-backup":
		return databaseBackup(ctx, args[1:])
	case "db-restore":
		return databaseRestore(ctx, args[1:])
	case "db-cutover":
		return databaseCutover(ctx, args[1:])
	case "serve":
		return serve(ctx, args[1:])
	case "apply-checklist-file":
		return applyChecklistFileCommand(ctx, args[1:], os.Stdin, os.Stdout)
	case "dispatch":
		return dispatchCommand(ctx, args[1:])
	case "dispatch-bind":
		return dispatchBindingCommand(ctx, args[1:])
	case "dispatch-reconcile":
		return dispatchControlCommand(ctx, args[1:])
	case "dispatch-auto":
		return automaticDispatchCommand(ctx, args[1:])
	case "notification-relay":
		return notificationRelayCommand(ctx, args[1:])
	case "codex-session":
		return codexSession(ctx, args[1:])
	case "stdio":
		return stdioProxy(ctx, args[1:])
	default:
		return command(ctx, args[0], args[1:])
	}
}

func initialize(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("init", flag.ContinueOnError)
	driver := driverFlag(flags)
	db := flags.String("db", defaultDB, "SQLite database file")
	if err := flags.Parse(args); err != nil {
		return err
	}
	store, closeDatabase, err := openDatabaseSchema(ctx, flags, *driver, *db, false)
	if err != nil {
		return err
	}
	defer func() { _ = closeDatabase.Close() }()
	switch *driver {
	case "mongodb":
		return auditNativeDatabase(ctx, store, "MongoDB")
	case "scylladb":
		return auditNativeDatabase(ctx, store, "ScyllaDB")
	default:
		return auditDatabase(ctx, store)
	}
}

func serve(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	driver := driverFlag(flags)
	db := flags.String("db", defaultDB, "SQLite database file")
	addr := flags.String("listen", defaultAddr, "Listen address")
	lease := flags.Duration("lease", hub.DefaultLease, "Task lease duration")
	reap := flags.Duration("reap-interval", 30*time.Second, "Expired lease scan interval")
	autoEvery := flags.Duration("dispatch-interval", 2*time.Second, "Automatic dispatch scan interval")
	cert := flags.String("tls-cert", "", "TLS certificate for network access")
	key := flags.String("tls-key", "", "TLS private key for network access")
	platform := flags.String("loopforge-url", os.Getenv("MANTIS_LOOPFORGE_URL"), "Authorized LoopForge server base URL")
	publicURL := flags.String("public-url", os.Getenv("MANTIS_PUBLIC_URL"), "External Hub base URL for rule templates")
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
	if (*cert == "") != (*key == "") || *reap <= 0 || *autoEvery <= 0 {
		return errors.New("supply both TLS paths and positive service intervals")
	}
	guard, err := readRequestGuard(os.Getenv("MANTIS_HUB_POLICY"))
	if err != nil {
		return err
	}
	var store *hub.Store
	var teamConsoleRegistrar consoleSessionRegistrar
	var postgresPortalRuntime *hub.PostgresRuntime
	var handler http.Handler
	var reapLeases func(context.Context) (int64, error)
	var expireRegistrations func(context.Context) (int64, error)
	var dispatchScheduler func(context.Context)
	var endpoint apiClient
	if *platform != "" {
		token := os.Getenv("MANTIS_LOOPFORGE_TOKEN")
		if token == "" {
			return errors.New("set MANTIS_LOOPFORGE_TOKEN on the Hub server to enable platform dispatch")
		}
		endpoint, err = newClient(*platform, token)
		if err != nil {
			return fmt.Errorf("invalid Hub execution platform: %w", err)
		}
	}
	switch *driver {
	case "sqlite":
		store, err = hub.Open(*db, hub.Options{Lease: *lease, PublicURL: *publicURL})
		if err != nil {
			return err
		}
		defer store.Close()
		var dispatch hub.DispatchStep
		var control hub.DispatchControlStep
		if endpoint.base != "" {
			dispatch = managedDispatchStep(store, endpoint)
			control = managedDispatchControl(store, endpoint)
			dispatchScheduler = func(ctx context.Context) { runAutomaticDispatch(ctx, store, endpoint, min(*autoEvery, *lease/3)) }
		}
		handler, err = hub.NewManagedHandler(store, os.Getenv("MANTIS_OWNER_TOKEN"), dispatch, control)
		if err != nil {
			return err
		}
		if err := auditDatabase(ctx, store); err != nil {
			return err
		}
		if err := store.VerifyReturnOwner(ctx, os.Getenv("MANTIS_OWNER_TOKEN")); err != nil {
			return err
		}
		reapLeases = store.Reap
		expireRegistrations = store.ExpireRegistrations
	case "postgres", "mongodb":
		if *lease != hub.DefaultLease {
			name := "PostgreSQL"
			if *driver == "mongodb" {
				name = "MongoDB"
			}
			return fmt.Errorf("the %s task runtime requires the default lease duration", name)
		}
		schema, closeDatabase, err := openTeamHub(ctx, flags, *driver)
		if err != nil {
			return err
		}
		defer func() { _ = closeDatabase.Close() }()
		tenant := os.Getenv("MANTIS_TENANT_ID")
		runtime, err := hub.NewTeamRuntime(ctx, schema, tenant, os.Getenv("MANTIS_OWNER_TOKEN"), *publicURL)
		if err != nil {
			return err
		}
		process, verify, schedule := managedRunnerRuntime(schema.RunnerDispatches(), tenant, endpoint, min(*autoEvery, *lease/3))
		dispatchScheduler = schedule
		handler, reapLeases = runtime.ManagedRunnerHandler(endpoint.base, process, verify), runtime.Reap
		expireRegistrations = runtime.ExpireRegistrations
		if *driver == "postgres" {
			postgresPortalRuntime = runtime
			ownerKey := os.Getenv("MANTIS_OWNER_TOKEN")
			teamConsoleRegistrar = func(ctx context.Context, in hub.AgentInput, session hub.InstanceRegistration) (hub.IssuedAgent, error) {
				return runtime.RegisterConsoleSession(ctx, ownerKey, in, session)
			}
		}
	case "scylladb":
		if *lease != hub.DefaultLease {
			return errors.New("the ScyllaDB task runtime requires the default lease duration")
		}
		backend, err := openScyllaRuntime(ctx, flags)
		if err != nil {
			return err
		}
		defer func() { _ = backend.Close() }()
		tenant := os.Getenv("MANTIS_TENANT_ID")
		runtime, err := hub.NewTeamTaskRuntime(ctx, backend, tenant, os.Getenv("MANTIS_OWNER_TOKEN"), *publicURL)
		if err != nil {
			return err
		}
		process, verify, schedule := managedRunnerRuntime(backend, tenant, endpoint, min(*autoEvery, *lease/3))
		dispatchScheduler = schedule
		handler, reapLeases = runtime.ManagedRunnerHandler(endpoint.base, process, verify), runtime.Reap
		expireRegistrations = runtime.ExpireRegistrations
	default:
		return fmt.Errorf("unknown database driver %q", *driver)
	}
	if file := os.Getenv("MANTIS_CONSOLE_ACCOUNTS_FILE"); file != "" {
		switch {
		case store != nil:
			handler, err = consoleRegistrationHandler(store, os.Getenv("MANTIS_OWNER_TOKEN"), file, handler)
		case teamConsoleRegistrar != nil:
			handler, err = withConsoleRegistration(file, handler, teamConsoleRegistrar)
		default:
			return errors.New("console account registration currently requires SQLite or PostgreSQL")
		}
		if err != nil {
			return err
		}
	}
	if file := os.Getenv("MANTIS_CONSOLE_PORTAL_KEY_FILE"); file != "" {
		switch {
		case store != nil:
			handler, err = hub.WithManagedConsolePortal(ctx, store, os.Getenv("MANTIS_OWNER_TOKEN"), file, handler)
		case postgresPortalRuntime != nil:
			handler, err = postgresPortalRuntime.WithManagedConsolePortal(ctx, file, handler)
		default:
			return errors.New("Portal console self-service currently requires SQLite or PostgreSQL")
		}
		if err != nil {
			return err
		}
	}
	handler = guard.Wrap(handler)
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
	server := &http.Server{
		Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 60 * time.Second, IdleTimeout: 60 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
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
	if dispatchScheduler != nil {
		scheduler, stopScheduler := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			dispatchScheduler(scheduler)
		}()
		defer func() {
			stopScheduler()
			<-done
		}()
	}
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
			count, err := reapLeases(ctx)
			if err != nil {
				slog.Error("lease reaper failed", "error", err)
			} else if count > 0 {
				slog.Info("released expired Hub leases", "count", count)
			}
			if _, err := expireRegistrations(ctx); err != nil {
				slog.Error("registration expiration failed", "error", err)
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
