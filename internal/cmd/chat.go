package cmd

import (
	"context"
	"fmt"
	"sse/internal/chatroom"
	"sse/internal/types"

	"github.com/rs/zerolog/log"
)

func ChatEnable(ctx context.Context, resource *chatroom.ResourceManager, cmdMsg types.Message) {
	// Add room(s) to blacklist
	if cmdMsg.Room == types.AllRooms {
		// Get all rooms from Redis
		pattern := fmt.Sprintf(types.AllRoomUserCountKey, types.GlcPushRoom)
		iter := resource.Rdb.Scan(ctx, 0, pattern, 0).Iterator()
		for iter.Next(ctx) {
			key := iter.Val()
			// Extract room name from key
			room := key[len(types.GlcPushRoom)+1 : len(key)-len(":user_count")]
			if room == types.AllRooms {
				log.Debug().Msg("AllRooms is a virtual room, skipping")
				continue
			}
			isMember, err := resource.Rdb.SIsMember(ctx, types.GlcPushOpen, room).Result()
			if err != nil {
				log.Error().Err(err).Str("room", room).Msg("Failed to check blacklist membership")
				continue
			}
			if isMember {
				log.Debug().Str("room", room).Msg("Room already blacklisted, skipping")
				continue
			}
			if err := resource.Rdb.SAdd(ctx, types.GlcPushOpen, room).Err(); err != nil {
				log.Error().Err(err).Str("room", room).Msg("Failed to add room to blacklist")
			} else {
				log.Info().Str("room", room).Msg("Added room to blacklist")
			}
		}
		if err := iter.Err(); err != nil {
			log.Error().Err(err).Msg("Error scanning for rooms")
		}

		// Also disconnect all current clients
		resource.ServerMux.Lock()
		for room := range resource.RoomClients {
			resource.DisconnectClients(room)
		}
		resource.ServerMux.Unlock()

	} else {
		isMember, err := resource.Rdb.SIsMember(ctx, types.GlcPushOpen, cmdMsg.Room).Result()
		if err != nil {
			log.Error().Err(err).Str("room", cmdMsg.Room).Msg("Failed to check blacklist membership")
			return
		}
		if isMember {
			log.Debug().Str("room", cmdMsg.Room).Msg("Room already blacklisted, skipping")
			return
		}
		if err := resource.Rdb.SAdd(ctx, types.GlcPushOpen, cmdMsg.Room).Err(); err != nil {
			log.Error().Err(err).Str("room", cmdMsg.Room).Msg("Failed to add room to blacklist")
		} else {
			log.Info().Str("room", cmdMsg.Room).Msg("Added room to blacklist")
		}
	}
}

func ChatDisable(ctx context.Context, resource *chatroom.ResourceManager, cmdMsg types.Message) {
	// Remove room(s) from blacklist
	if cmdMsg.Room == types.AllRooms {
		// Get all rooms from Redis
		pattern := fmt.Sprintf(types.AllRoomUserCountKey, types.GlcPushRoom)
		iter := resource.Rdb.Scan(ctx, 0, pattern, 0).Iterator()
		for iter.Next(ctx) {
			key := iter.Val()
			// Extract room name from key
			room := key[len(types.GlcPushRoom)+1 : len(key)-len(":user_count")]
			isMember, err := resource.Rdb.SIsMember(ctx, types.GlcPushOpen, room).Result()
			if err != nil {
				log.Error().Err(err).Str("room", room).Msg("Failed to check blacklist membership")
				continue
			}
			if !isMember {
				log.Debug().Str("room", room).Msg("Room not blacklisted, skipping")
				continue
			}
			if err := resource.Rdb.SRem(ctx, types.GlcPushOpen, room).Err(); err != nil {
				log.Error().Err(err).Str("room", room).Msg("Failed to remove room from blacklist")
			} else {
				log.Info().Str("room", room).Msg("Removed room from blacklist")
			}
		}
		if err := iter.Err(); err != nil {
			log.Error().Err(err).Msg("Error scanning for rooms")
		}
	} else {
		isMember, err := resource.Rdb.SIsMember(ctx, types.GlcPushOpen, cmdMsg.Room).Result()
		if err != nil {
			log.Error().Err(err).Str("room", cmdMsg.Room).Msg("Failed to check blacklist membership")
			return
		}
		if !isMember {
			log.Debug().Str("room", cmdMsg.Room).Msg("Room not blacklisted, skipping")
			return
		}
		if err := resource.Rdb.SRem(ctx, types.GlcPushOpen, cmdMsg.Room).Err(); err != nil {
			log.Error().Err(err).Str("room", cmdMsg.Room).Msg("Failed to remove room from blacklist")
		} else {
			log.Info().Str("room", cmdMsg.Room).Msg("Removed room from blacklist")
		}
	}
}
