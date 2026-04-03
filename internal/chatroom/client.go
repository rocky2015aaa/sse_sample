package chatroom

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sse/internal/config"
	"sse/internal/types"
	"sync/atomic"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/rs/zerolog/log"
)

type Client struct {
	ID     string
	Room   string
	UserID string
	IsAnon bool
	Ctx    context.Context
	Cancel context.CancelFunc
	Writer http.ResponseWriter
	MsgCh  chan string
}

func CreateClient(w http.ResponseWriter, anonCount *uint64, room, userID string, isAnon bool) *Client {
	ctx, cancel := context.WithCancel(context.Background())
	return &Client{
		ID:     fmt.Sprintf("%s:%d", room, time.Now().UnixNano()),
		Room:   room,
		UserID: userID,
		IsAnon: isAnon,
		Ctx:    ctx,
		Cancel: cancel,
		Writer: w,
		MsgCh:  make(chan string, 10),
	}
}

func CleanupClient(ctx context.Context, resource *ResourceManager, client *Client,
	isShutdown *atomic.Bool, room, channel string) {
	if client.Ctx.Err() != nil {
		ctx = context.Background()
	}
	DecreaseUserCount(ctx, resource.Rdb, resource.Config, room, client.IsAnon)
	if !isShutdown.Load() {
		userLeave(ctx, resource.Rdb, room, client.UserID, channel)
	}
}

func IncreaseUserCount(ctx context.Context, rdb redis.UniversalClient, config *config.Config, room string, userId string, isAnon bool) {
	// Add userId to the viewer set (to prevent duplicate counts)
	viewerSetKey := fmt.Sprintf(types.ViewCountKey, room)
	_, err := rdb.Incr(ctx, viewerSetKey).Result()
	if err != nil {
		log.Error().
			Err(err).
			Str("room", room).
			Msg("Error incrementing user count")
		return
	}

	// Increment total user count
	userCountKey := GetUserCountKey(room)
	newCount, err := rdb.Incr(ctx, userCountKey).Result()
	if err != nil {
		log.Error().
			Err(err).
			Str("room", room).
			Msg("Error incrementing user count")
	}

	// Set expiration for total user count
	if err := rdb.Expire(ctx, userCountKey, 24*time.Hour).Err(); err != nil {
		log.Error().
			Err(err).
			Str("key", userCountKey).
			Msg("Error setting expiration for userCountKey")
	}

	// If anonymous user, increment anonymous user count
	if isAnon {
		anonCountKey := GetAnonCountKey(room)
		if err := rdb.Incr(ctx, anonCountKey).Err(); err != nil {
			log.Error().
				Err(err).
				Str("room", room).
				Msg("Error incrementing anonymous user count")
		}
		if err := rdb.Expire(ctx, anonCountKey, 24*time.Hour).Err(); err != nil {
			log.Error().
				Err(err).
				Str("key", anonCountKey).
				Msg("Error setting expiration for anonCountKey")
		}
	}

	// Update online count
	if err := checkAndUpdateOnlineCount(ctx, rdb, config, room, newCount); err != nil {
		log.Error().
			Err(err).
			Str("room", room).
			Msg("Error updating online count")
	}
}

func DecreaseUserCount(ctx context.Context, rdb redis.UniversalClient, config *config.Config, room string, isAnon bool) {
	userCountKey := GetUserCountKey(room)
	// Decrement room user count
	currentCount, err := rdb.Get(ctx, userCountKey).Int()
	if err != nil && err != redis.Nil {
		log.Error().
			Err(err).
			Str("room", room).
			Msg("Error getting user count")
	} else if currentCount > 0 {
		newCount, err := rdb.Decr(ctx, userCountKey).Result()
		if err != nil {
			log.Error().
				Err(err).
				Str("room", room).
				Msg("Error decrementing user count")
		}
		// Check and update online count
		if err := checkAndUpdateOnlineCount(ctx, rdb, config, room, newCount); err != nil {
			log.Error().
				Err(err).
				Str("room", room).
				Msg("Error updating online count")
		}
	} else {
		log.Warn().Str("room", room).Msg("User count already 0, skip Decr")
	}

	// If anonymous user, decrement anonymous user count
	if isAnon {
		anonCountKey := GetAnonCountKey(room)
		currentAnon, err := rdb.Get(ctx, anonCountKey).Int()
		if err != nil && err != redis.Nil {
			log.Error().
				Err(err).
				Str("room", room).
				Msg("Error getting anon count")
		} else if currentAnon > 0 {
			if err := rdb.Decr(ctx, anonCountKey).Err(); err != nil {
				log.Error().
					Err(err).
					Str("room", room).
					Msg("Error decrementing anonymous user count")
			}
		} else {
			log.Warn().
				Str("room", room).
				Msg("Anon count already 0, skip Decr")
		}
	}
}

// PublishOnlineCount Publish online count message
func PublishOnlineCount(ctx context.Context, rdb redis.UniversalClient, room string, count int64) error {
	msgId, err := GetNextMessageID(ctx, rdb, room)
	if err != nil {
		return fmt.Errorf("error getting message ID: %w", err)
	}

	// Send online count message
	countData := types.OnlineCountData{
		Count: count,
	}
	data, _ := json.Marshal(countData)
	msg := types.Message{
		Room: room,
		Meta: types.MsgMeta{
			Id:   msgId,
			Time: time.Now().Format(time.RFC3339),
			Type: types.MsgTypeOnlineCount,
		},
		Data: data,
	}
	msgData, _ := json.Marshal(msg)
	channel := GetChannel(room)
	err = rdb.Publish(ctx, channel, string(msgData)).Err()
	if err != nil {
		return fmt.Errorf("error publishing online count message: %w", err)
	}

	log.Info().
		Str("room", room).
		Int64("count", count).
		Int64("msgId", msgId).
		Msg("Published online count message")
	return nil
}

func userLeave(ctx context.Context, rdb redis.UniversalClient, room, userId, channel string) {
	msgId, err := GetNextMessageID(ctx, rdb, room)
	if err != nil {
		log.Error().
			Err(err).
			Msg("Error getting message ID for leave message")
		return
	}

	// Send user leave message
	leaveData := types.LeaveData{
		UserId: userId,
	}
	data, _ := json.Marshal(leaveData)
	msg := types.Message{
		Room: room,
		Meta: types.MsgMeta{
			Id:   msgId,
			Time: time.Now().Format(time.RFC3339),
			Type: types.MsgTypeLeave,
		},
		Data: data,
	}
	msgData, _ := json.Marshal(msg)
	err = rdb.Publish(ctx, channel, string(msgData)).Err()
	if err != nil {
		log.Error().Err(err).Str("channel", channel).Msg("Error publishing leave message")
	}
	log.Info().
		Str("room", room).
		Str("user", userId).
		Int64("msgId", msgId).
		Msg("Published leave message")
}
