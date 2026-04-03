package app

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sse/cmd/server/app/executors"
	"sse/internal/chatroom"
	"sse/internal/config"
	"sse/internal/types"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog/log"
)

// startPeriodicOnlineCountUpdate Start periodic online count update timer
func (s *SSEServer) StartPeriodicOnlineCountUpdate(ctx context.Context, config *config.Config) {
	// Create timer, interval set to config update interval
	s.ticker = time.NewTicker(time.Duration(config.OnlineCount.UpdateInterval) * time.Second)

	go func() {
		for {
			select {
			case <-s.ticker.C:
				// Get user count for all rooms
				pattern := fmt.Sprintf(types.AllRoomUserCountKey, types.GlcPushRoom)
				iter := s.Resources.Rdb.Scan(ctx, 0, pattern, 0).Iterator()
				for iter.Next(ctx) {
					key := iter.Val()
					// Extract room name from key
					room := key[len(types.GlcPushRoom)+1 : len(key)-len(":user_count")]

					// Get current user count
					count, err := s.Resources.Rdb.Get(ctx, key).Int64()
					if err != nil {
						if err != redis.Nil {
							log.Error().Err(err).Str("key", key).Msg("Error getting user count")
						}
						continue
					}

					// Send online count update
					if err := chatroom.PublishOnlineCount(ctx, s.Resources.Rdb, room, count); err != nil {
						log.Error().Err(err).Str("room", room).Msg("Error publishing periodic online count")
					}
				}
				if err := iter.Err(); err != nil {
					log.Error().Err(err).Msg("Error scanning for user count keys")
				}
			case <-s.done:
				s.ticker.Stop()
				return
			}
		}
	}()
}

// HealthHandler handles health check requests
func (s *SSEServer) sseHandler(w http.ResponseWriter, r *http.Request) {
	room, statusCode, err := s.validateRoom(r)
	if err != nil {
		http.Error(w, err.Error(), statusCode)
		return
	}

	// Get user ID
	// Get auth key and look up user ID
	authKey := r.URL.Query().Get("auth_key")
	var userID string
	isAnon := false
	if authKey != "" {
		// Look up user ID from Redis hash map
		redisKey := fmt.Sprintf("%s:%s:%s", types.GlcPushAuth, room, authKey)
		userID, err = s.Resources.Rdb.Get(r.Context(), redisKey).Result()
		if err != nil {
			if err == redis.Nil {
				http.Error(w, "Unauthorized", http.StatusUnauthorized)
				return
			}
			log.Error().Err(err).Str("auth_key", authKey).Msg("Error looking up user ID")
			http.Error(w, "Internal server error", http.StatusInternalServerError)
			return
		}
	} else {
		userID = chatroom.GetNextAnonID(&s.anonCount)
		isAnon = true
	}

	// Get message type
	// msgType := r.URL.Query().Get("msg_type")

	// Print debug information
	log.Debug().
		Str("method", r.Method).
		Str("url", r.URL.String()).
		Msg("Received SSE connection request")

	acceptHeader := r.Header.Get("Accept")
	if !strings.Contains(acceptHeader, "text/event-stream") {
		log.Info().
			Str("client_ip", r.RemoteAddr).
			Str("accept", acceptHeader).
			Msg("Non-SSE request detected, skipping SSE stream")
		w.WriteHeader(http.StatusNoContent)
		return
	}

	// Set SSE headers
	s.prepareSSEHeaders(w)
	// Create new client
	client := chatroom.CreateClient(w, &s.anonCount, room, userID, isAnon)

	// // Send initial ping to trigger 'open' event on EventSource
	// fmt.Fprintf(client.Writer, ": connected\n\n")
	// if flusher, ok := client.Writer.(http.Flusher); ok {
	// 	flusher.Flush()
	// }

	// Create StreamWriter
	ctx := client.Ctx
	// if it's the first client in the room, create a new Redis Subscription, and launch a goroutine to dispatch messages to all clients in the room
	channel := chatroom.GetChannel(room)
	if _, exists := s.Resources.RoomSubs[room]; !exists {
		s.Resources.TrySubscribeRoomChannel(ctx, room, channel)
	}

	// // Add to client list
	// chatroom.AddClient(s.Resources.RoomLocks, s.Resources.RoomClients, client)

	// Get message ID
	msgId, err := chatroom.GetNextMessageID(ctx, s.Resources.Rdb, room)
	if err != nil {
		log.Error().Err(err).Msg("Error getting message ID")
		return
	}

	// Send initial connection message to Redis
	enterData := types.EnterData{
		UserId: userID,
		Text:   fmt.Sprintf("user %s has joined", userID),
	}
	data, _ := json.Marshal(enterData)
	msg := types.Message{
		Room: room,
		Meta: types.MsgMeta{
			Id:   msgId,
			Time: time.Now().Format(time.RFC3339),
			Type: types.MsgTypeEnter,
		},
		Data: data,
	}
	msgData, _ := json.Marshal(msg)
	// Message handling logic
	chatroom.IncreaseUserCount(ctx, s.Resources.Rdb, s.Resources.Config, room, client.UserID, client.IsAnon)
	// Add to client list
	chatroom.AddClient(s.Resources.RoomLocks, s.Resources.RoomClients, client)
	if roomClients, ok := s.Resources.RoomClients[room]; ok {
		for _, client := range roomClients {
			fmt.Fprintf(client.Writer, "data: %s\n\n", string(msgData))
			client.Writer.(http.Flusher).Flush()
		}
	}

	defer chatroom.CleanupClient(ctx, s.Resources, client, &s.isShutdown, room, channel)

	log.Info().
		Str("client", client.ID).
		Str("user", client.UserID).
		Str("room", room).
		Msg("Client connected")

	for {
		select {
		case msg, ok := <-client.MsgCh:
			if !ok {
				log.Debug().
					Str("client", client.ID).
					Str("user", client.UserID).
					Msg("Redis channel closed")
				return
			}
			log.Debug().
				Str("channel", channel).
				Str("payload", msg).
				Msg("Received message from roomMessageDispatcher")
			s.processMessage(ctx, client, msg, room)
			log.Debug().
				Str("client", client.ID).
				Str("user", client.UserID).
				Str("payload", msg).
				Msg("Sent message to client")
		case <-ctx.Done():
			log.Info().
				Str("client", client.ID).
				Str("user", client.UserID).
				Msg("Client disconnected")
			return
		case <-r.Context().Done():
			log.Info().
				Str("client", client.ID).
				Str("user", client.UserID).
				Msg("Client connection closed")
			return
		}
	}
}

func (s *SSEServer) processMessage(ctx context.Context, client *chatroom.Client, msg, room string) {
	log.Debug().
		Str("channel", client.Room).
		Str("payload", msg).
		Msg("Received message")

	executors.HandleMessage(ctx, s.Resources, client, msg, room)
	// Directly send Redis message content, no need to wrap again
	// fmt.Fprintf(w, "data: %s\n\n", msg)
	// w.(http.Flusher).Flush()
}
