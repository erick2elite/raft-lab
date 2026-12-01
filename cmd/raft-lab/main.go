package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"raft-lab/internal/cluster"
	"raft-lab/internal/server"
	"raft-lab/web"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	nodes := flag.Int("nodes", 5, "number of Raft nodes in the cluster")
	dataDir := flag.String("data", "./data", "directory for per-node persistent state and logs")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	c, err := cluster.New(cluster.Config{
		NodeCount: *nodes,
		DataDir:   *dataDir,
		Logger:    logger,
	})
	if err != nil {
		logger.Error("init cluster failed", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := c.Start(ctx); err != nil {
		logger.Error("start cluster failed", "err", err)
		os.Exit(1)
	}

	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           server.New(c, web.Assets),
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		fmt.Printf("raft-lab listening on http://localhost%s (%d nodes, data in %s)\n", *addr, *nodes, *dataDir)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
	case err := <-errCh:
		if err != nil {
			logger.Error("http server error", "err", err)
		}
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutCtx)
	c.Close()

	fmt.Printf("data in %s — restart to replay.\n", *dataDir)
}
