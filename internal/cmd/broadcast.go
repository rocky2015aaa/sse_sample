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

func BroadCast(ctx context.Context, resource *chatroom.ResourceManager, cmdMsg types.Message) error {
	//allRooms := cmdMsg.Room
	roomList := map[string]bool{}
	for id, _ := range resource.RoomClients {
		idParts := strings.Split(id, ":")
		if _, ok := roomList[idParts[0]]; !ok {
			roomList[idParts[0]] = true
		}
	}
	for room, _ := range roomList {
		msgId, err := chatroom.GetNextMessageID(ctx, resource.Rdb, room)
		if err != nil {
			return fmt.Errorf("error getting message ID: %w", err)
		}

		cmdBroadCast := types.CmdBroadcastData{}
		err = json.Unmarshal(cmdMsg.Data, &cmdBroadCast)
		if err != nil {
			return fmt.Errorf("error publishing broadcast message: %w", err)
		}
		// Send online count message
		announcementData := types.AnnouncementData(cmdBroadCast)
		data, err := json.Marshal(announcementData)
		if err != nil {
			return fmt.Errorf("error publishing broadcast message: %w", err)
		}
		msg := types.Message{
			Room: room,
			Meta: types.MsgMeta{
				Id:   msgId,
				Time: time.Now().Format(time.RFC3339),
				Type: types.MsgTypeAnnouncement,
			},
			Data: data,
		}
		msgData, _ := json.Marshal(msg)
		channel := chatroom.GetChannel(room)
		err = resource.Rdb.Publish(ctx, channel, string(msgData)).Err()
		if err != nil {
			return fmt.Errorf("error publishing broadcast message: %w", err)
		}

		log.Info().
			Str("room", room).
			Str("text", announcementData.Text).
			Int64("msgId", msgId).
			Msg("Published broadcast message")
	}

	return nil
}
