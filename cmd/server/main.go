package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"time"

	"sse/cmd/server/app"
	"sse/cmd/server/app/executors"
	"sse/internal/config"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

func main() {
	// Load config file
	config, err := config.LoadConfig()
	if err != nil {
		log.Fatal().Err(err).Msg("Error loading config")
	}
	initLogger(config.Log.Level)
	serverPort := resolvePort(config.Server.Port)
	// Create SSE server
	server := app.NewSSEServer(config)
	defer server.GetRedis().Close()

	// Start online count update
	//server.StartPeriodicOnlineCountUpdate(context.Background(), config)
	defer server.StopPeriodicOnlineCountUpdate()

	// Subscribe node command channel (cmd_reset related logic)
	go executors.StartCmdMangaer(context.Background(), server.Resources)

	// Setup routes
	mux := server.SetupRoutes()
	// Static file service
	mux.Handle("/", http.FileServer(http.Dir("./static")))

	// Create HTTP server
	srv := &http.Server{
		Addr:    fmt.Sprintf(":%d", serverPort),
		Handler: mux,
	}

	// Start server
	go runServer(srv, serverPort)
	app.WaitForShutdown(srv, server)
}

func initLogger(logLevel string) {
	// Configure zerolog
	zerolog.TimeFieldFormat = time.RFC3339
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stdout, TimeFormat: time.RFC3339})

	// Set log level
	level, err := zerolog.ParseLevel(logLevel)
	if err != nil {
		log.Fatal().Err(err).Msg("Invalid log level in config")
	}
	zerolog.SetGlobalLevel(level)
}

func resolvePort(configPort int) int {
	// Define command line arguments
	port := flag.Int("port", 0, "Server port (overrides config file)")
	flag.Parse()
	// Determine used port
	if *port == 0 {
		*port = configPort
	}
	return *port
}

func runServer(srv *http.Server, serverPort int) {
	log.Info().Int("port", serverPort).Msg("Server starting")
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal().Err(err).Msg("Error starting server")
	}
}
