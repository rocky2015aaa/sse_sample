package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"sse/internal/chatroom"
	"sse/internal/types"
	"strings"
	"time"

	"github.com/rs/zerolog/log"
)

func Reset(ctx context.Context, resource *chatroom.ResourceManager, cmdChannel string, cmdMsg types.Message) {
	// Check if it's reset completion message
	var status struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(cmdMsg.Data, &status); err == nil && status.Status == "done" {
		// This is reset completion message, disconnect clients for the specified room
		resource.ServerMux.Lock()
		for room := range resource.RoomClients {
			if cmdMsg.Room == types.AllRooms || room == cmdMsg.Room {
				resource.DisconnectClients(room)
			}
		}
		resource.ServerMux.Unlock()

		log.Info().Str("room", cmdMsg.Room).Msg("Disconnected clients after reset")
		return
	}

	log.Info().Msg("Processing cmd_reset command")

	// Try to acquire distributed lock
	lockKey := fmt.Sprintf(types.ResetLockKey, types.GlcPushNode)
	locked, err := resource.Rdb.SetNX(ctx, lockKey, "1", 30*time.Second).Result()
	if err != nil {
		log.Error().Err(err).Msg("Failed to acquire reset lock")
		return
	}
	if !locked {
		log.Info().Msg("Another node is handling reset command")
		return
	}
	defer resource.Rdb.Del(ctx, lockKey)

	// Clear room counters based on cmdMsg.Room
	var pattern string
	if cmdMsg.Room == types.AllRooms {
		pattern = fmt.Sprintf("%s:*", types.GlcPushRoom)
	} else {
		pattern = fmt.Sprintf("%s:%s:*", types.GlcPushRoom, cmdMsg.Room)
	}

	log.Debug().
		Str("room", cmdMsg.Room).
		Str("pattern", pattern).
		Msg("Scanning for keys to reset")

	iter := resource.Rdb.Scan(ctx, 0, pattern, 0).Iterator()
	for iter.Next(ctx) {
		key := iter.Val()
		log.Debug().
			Str("key", key).
			Msg("Found key to check")
		if strings.HasSuffix(key, ":user_count") ||
			strings.HasSuffix(key, ":anon_count") ||
			strings.HasSuffix(key, ":max_msg_id") {
			if err := resource.Rdb.Del(ctx, key).Err(); err != nil {
				log.Error().Err(err).Str("key", key).Msg("Failed to delete key")
			} else {
				log.Info().Str("key", key).Msg("Deleted key")
			}
		}
	}
	if err := iter.Err(); err != nil {
		log.Error().Err(err).Msg("Error scanning for keys")
	}

	// Publish reset completion message
	doneMsg := types.Message{
		Room: cmdMsg.Room,
		Meta: types.MsgMeta{
			Id:   cmdMsg.Meta.Id,
			Time: time.Now().Format(time.RFC3339),
			Type: types.MsgTypeCmdReset,
		},
		Data: []byte(`{"status":"done"}`),
	}
	doneBytes, _ := json.Marshal(doneMsg)
	if err := resource.Rdb.Publish(ctx, cmdChannel, string(doneBytes)).Err(); err != nil {
		log.Error().Err(err).Msg("Failed to publish reset done message")
	}

	// // Disconnect client connections for the specified room(s)
	// resource.ServerMux.Lock()
	// for room := range resource.RoomClients {
	// 	if cmdMsg.Room == types.AllRooms || room == cmdMsg.Room {
	// 		resource.DisconnectClients(room)
	// 	}
	// }
	// resource.ServerMux.Unlock()

	log.Info().Str("room", cmdMsg.Room).Msg("Reset completed")
}
