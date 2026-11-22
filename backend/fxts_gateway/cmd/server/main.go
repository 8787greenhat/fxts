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

	server := &http.Server{
		Addr:    net.JoinHostPort(config.Host, config.Port),
		Handler: logger.RequestLogger(handler.JSONErrors(mux)),
	}

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.ListenAndServe()
	}()

	logger.L.Info("server: listening", "addr", server.Addr)

	select {
	case err := <-serveErr:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		logger.L.Info("server: shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		return server.Shutdown(shutdownCtx)
	}
}
