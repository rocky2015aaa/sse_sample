package app

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"sse/internal/chatroom"
	"sse/internal/config"
	"sse/internal/util"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/rs/zerolog/log"
)

type SSEServer struct {
	Resources  *chatroom.ResourceManager
	anonCount  uint64
	ticker     *time.Ticker
	done       chan struct{}
	isShutdown atomic.Bool
}

func NewSSEServer(config *config.Config) *SSEServer {
	var rdb redis.UniversalClient
	redisMode := config.Redis.Mode

	// 如果 mode 为空，默认为 cluster
	if redisMode == "" {
		redisMode = "cluster"
	}
	if redisMode == "cluster" {
		addr, _ := util.ParseRedisAddr(config.Redis.Addr)
		rdb = redis.NewClusterClient(&redis.ClusterOptions{
			Addrs: []string{addr},
		})
	} else {
		// Single mode only take the first address
		addr, db := util.ParseRedisAddr(config.Redis.Addr)
		rdb = redis.NewClient(&redis.Options{
			Addr: addr,
			DB:   db,
		})
	}
	return &SSEServer{
		// config: config,
		Resources: &chatroom.ResourceManager{
			Config:          config,
			RoomSubs:        make(map[string]*redis.PubSub),
			RoomClients:     make(map[string]map[string]*chatroom.Client),
			RoomLocks:       make(map[string]*sync.RWMutex),
			RoomDispatchers: make(map[string]context.CancelFunc),

			Rdb: rdb,
		},
		anonCount: 0,
		done:      make(chan struct{}),
	}
}

// SetupRoutes configures all the routes for the application
func (s *SSEServer) SetupRoutes() *http.ServeMux {
	mux := http.NewServeMux()

	// Health check endpoint
	mux.HandleFunc("/health", s.healthHandler)
	mux.HandleFunc("/chat/", s.sseHandler)
	mux.HandleFunc("/test/", s.postChatMessageHandler)

	return mux
}

// cleanup all rooms
func (s *SSEServer) CleanupAllRooms() {
	s.Resources.ServerMux.Lock()
	defer s.Resources.ServerMux.Unlock()

	for room := range s.Resources.RoomClients {
		s.Resources.CleanupRoomResources(room)
	}
	s.Resources.RoomSubs = make(map[string]*redis.PubSub)
	s.Resources.RoomClients = make(map[string]map[string]*chatroom.Client)
	s.Resources.RoomLocks = make(map[string]*sync.RWMutex)
	s.Resources.RoomDispatchers = make(map[string]context.CancelFunc)
}

func WaitForShutdown(srv *http.Server, server *SSEServer) {
	// Create a context for graceful shutdown
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Wait for interrupt signal
	<-ctx.Done()

	// Mark server as shutting down
	server.SetIsShutdown(true)

	// clean up room resources
	server.CleanupAllRooms()

	// Create a context with timeout for shutting down server
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Shutdown server
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error().Err(err).Msg("Error shutting down server")
	}

	log.Info().Msg("Server stopped gracefully")
}
