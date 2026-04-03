package messages

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sse/internal/chatroom"
	"sse/internal/types"

	"github.com/rs/zerolog/log"
)

type MessageEnter types.EnterData

func (m *MessageEnter) Validate() error {
	// Validation logic
	if m.UserId == "" {
		return errors.New("user_id is required")
	}
	if m.Text == "" {
		return errors.New("text is required")
	}
	return nil
}

func (m *MessageEnter) Handle(ctx context.Context,
	resource *chatroom.ResourceManager, client *chatroom.Client, msg, room string) error {
	// TODO: Check for duplicate connections by same user and handle accordingly
	// TODO: Broadcast enter message to other clients in the room
	// TODO: Consider persisting entry time or logging it for analytics/debugging

	// Prevent forged enter message by validating user ID in payload
	if m.UserId != client.UserID {
		log.Info().Str("client.UserID ", client.UserID).Str("Enter.UserID", m.UserId).Msg("Enter user is different")
		return nil
	}

	// Check for duplicate connection by the same user
	if existingClient, existing := chatroom.FindClientByUserID(resource.RoomLocks, resource.RoomClients, room, client.UserID); existing {
		log.Info().
			Str("user_id", client.UserID).
			Str("existing_client_id", existingClient.ID).
			Str("new_client_id", client.ID).
			Msg("Duplicate user detected, ignoring new enter")
		return nil
	}

	kickKey := fmt.Sprintf(types.KickKey, client.UserID)
	exists, err := resource.Rdb.Exists(ctx, kickKey).Result()
	if err != nil {
		log.Error().Err(err).Str("key", kickKey).Msg("Error getting kick key")
		return err
	}
	if exists > 0 {
		log.Info().Str("key", kickKey).Msg("Client was kicked before")
		return nil
	}

	// Message handling logic
	chatroom.IncreaseUserCount(ctx, resource.Rdb, resource.Config, room, client.UserID, client.IsAnon)

	// Add to client list
	chatroom.AddClient(resource.RoomLocks, resource.RoomClients, client)
	fmt.Fprintf(client.Writer, "data: %s\n\n", msg)
	client.Writer.(http.Flusher).Flush()
	return nil
}
