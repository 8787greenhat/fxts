// Command server runs the fxts_gateway HTTP API.
package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"fxts_gateway/internal/config"
	"fxts_gateway/internal/handler"
	"fxts_gateway/internal/logger"
	"fxts_gateway/internal/repo"
	"fxts_gateway/internal/service"
)

// shutdownTimeout bounds how long in-flight requests may finish after SIGINT or
// SIGTERM, which is how podman stops the container.
const shutdownTimeout = 10 * time.Second

func main() {
	if err := run(); err != nil {
		logger.L.Error(err.Error())
		os.Exit(1)
	}
}

func run() error {
	if err := config.Load(); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := repo.Open(ctx, config.DatabaseURL, config.MaxConns)
	if err != nil {
		return err
	}
	defer db.Close()

	if err := db.ApplySchema(ctx); err != nil {
		return err
	}

	users := repo.NewUsers(db)
	tokens := repo.NewTokens(db)
	if err := service.SeedAdmin(ctx, users, config.AdminUsername, config.AdminPassword); err != nil {
		return err
	}

	authService := service.NewAuth(users, tokens)
	userService := service.NewUsers(users, tokens)
	mux := handler.Routes(
		handler.NewAuthHandler(authService),
		handler.NewUserHandler(userService, authService),
	)

	// The sweep runs on the request pool but not on the request path. Joining it
	// below is what stops it from reaching a pool that has already been closed.
	sweepDone := make(chan struct{})
	if config.TokenSweepInterval > 0 {
		go runTokenSweep(ctx, tokens, config.TokenSweepInterval, sweepDone)
		logger.L.Info("server: sweeping expired refresh tokens", "interval", config.TokenSweepInterval)
	} else {
		close(sweepDone)
		logger.L.Warn("server: refresh-token sweep disabled, TOKEN_SWEEP_INTERVAL=0")
	}

	server := &http.Server{
		Addr:    net.JoinHostPort(config.Host, config.Port),
		Handler: logger.RequestLogger(handler.JSONErrors(mux)),
	}

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.ListenAndServe()
	}()

	logger.L.Info("server: listening", "addr", server.Addr)

	var serveResult error
	select {
	case err := <-serveErr:
		serveResult = err
		stop() // cancel ctx so the sweep ends instead of ticking forever
	case <-ctx.Done():
		logger.L.Info("server: shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		serveResult = server.Shutdown(shutdownCtx)
	}

	<-sweepDone
	if errors.Is(serveResult, http.ErrServerClosed) {
		return nil
	}
	return serveResult
}
