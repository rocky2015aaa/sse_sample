package chatroom

import (
	"context"
	"sse/internal/config"
	"sync"

	"github.com/go-redis/redis/v8"
	"github.com/rs/zerolog/log"
)

type ResourceManager struct {
	Config          *config.Config
	RoomSubs        map[string]*redis.PubSub
	RoomClients     map[string]map[string]*Client
	RoomLocks       map[string]*sync.RWMutex
	RoomDispatchers map[string]context.CancelFunc

	ServerMux sync.RWMutex

	Rdb redis.UniversalClient
}

func (r *ResourceManager) TrySubscribeRoomChannel(ctx context.Context, room string, channel string) {
	// if server.rooms[room] is empty, it means the first client is connecting to the room, so we need to create a new channel for the room
	r.ServerMux.Lock()
	defer r.ServerMux.Unlock()
	if _, exists := r.RoomSubs[room]; !exists {
		// Subscribe to Redis channel
		log.Info().Str("channel", channel).Msg("Subscribing to Redis channel")
		pubsub := r.Rdb.Subscribe(ctx, channel)
		roomCh := pubsub.Channel()
		r.RoomSubs[room] = pubsub
		r.RoomClients[room] = make(map[string]*Client)
		r.RoomLocks[room] = &sync.RWMutex{}

		// launch a goroutine to dispatch messages to the client
		roomCtx, roomCancel := context.WithCancel(context.Background())
		r.RoomDispatchers[room] = roomCancel

		go r.roomMessageDispatcher(roomCtx, room, roomCh, channel)
	}
}

func (r *ResourceManager) roomMessageDispatcher(ctx context.Context, room string, roomCh <-chan *redis.Message, channel string) {
	log.Info().Str("room", room).Str("channel", channel).Msg("Starting room message dispatcher")

	for {
		select {
		case msg, ok := <-roomCh:
			if !ok {
				log.Debug().Str("room", room).Msg("Redis channel closed")
				return
			}

			log.Debug().
				Str("channel", channel).
				Str("payload", msg.Payload).
				Msg("Received message from Redis")

			// broadcast message to all clients in the room
			r.RoomLocks[room].RLock()
			clients := r.RoomClients[room]
			// snapshot clients
			clientsSnapshot := make([]*Client, 0, len(clients))
			for _, client := range clients {
				clientsSnapshot = append(clientsSnapshot, client)
			}
			r.RoomLocks[room].RUnlock()
			for _, client := range clientsSnapshot {
				select {
				case client.MsgCh <- msg.Payload:
				default:
					log.Warn().Str("client", client.ID).Msg("Failed to send message to client")
				}
			}
		case <-ctx.Done():
			log.Info().Str("room", room).Msg("Room message dispatcher stopped")
			return
		}
	}
}

func (r *ResourceManager) CleanupRoomResources(room string) {
	log.Info().Str("room", room).Msg("Cleaning up room resources")

	roomLock, roomLockExists := r.RoomLocks[room]
	if !roomLockExists {
		return
	}
	roomLock.Lock()
	defer roomLock.Unlock()

	// cancel room dispatcher
	if cancel, exists := r.RoomDispatchers[room]; exists {
		cancel()
		delete(r.RoomDispatchers, room)
	}

	// close redis subscription
	if pubsub, exists := r.RoomSubs[room]; exists {
		pubsub.Close()
		delete(r.RoomSubs, room)
	}

	// delete room related data structures
	delete(r.RoomClients, room)
	delete(r.RoomLocks, room)
}

// disconnect all clients in the room
func (r *ResourceManager) DisconnectClients(room string) {
	roomLock, roomLockExists := r.RoomLocks[room]
	if !roomLockExists {
		return
	}
	roomLock.Lock()
	defer roomLock.Unlock()

	clients := r.RoomClients[room]
	for _, client := range clients {
		log.Debug().
			Str("client", client.ID).
			Str("room", room).
			Msg("Disconnecting client")
		client.Cancel()
		delete(clients, client.ID)
	}
}
