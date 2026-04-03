package executors

import (
	"context"
	"encoding/json"
	"fmt"
	"sse/internal/chatroom"
	"sse/internal/cmd"
	"sse/internal/types"

	"github.com/rs/zerolog/log"
)

func StartCmdMangaer(ctx context.Context, resource *chatroom.ResourceManager) {
	cmdChannel := fmt.Sprintf(types.CmdKey, types.GlcPushNode)
	cmdPubsub := resource.Rdb.Subscribe(ctx, cmdChannel)
	defer cmdPubsub.Close()

	log.Info().Str("channel", cmdChannel).Msg("Subscribed to node command channel")

	for msg := range cmdPubsub.Channel() {
		log.Info().
			Str("channel", cmdChannel).
			Str("payload", msg.Payload).
			Msg("Received node command")

		// Parse message
		var cmdMsg types.Message
		if err := json.Unmarshal([]byte(msg.Payload), &cmdMsg); err != nil {
			log.Error().Err(err).Msg("Failed to parse command message")
			continue
		}

		// Handle cmd_reset command
		if cmdMsg.Meta.Type == types.MsgTypeCmdReset {
			cmd.Reset(ctx, resource, cmdChannel, cmdMsg)
		} else if cmdMsg.Meta.Type == types.MsgTypeCmdChat {
			// Parse chat command data
			var chatData types.CmdChatData
			if err := json.Unmarshal(cmdMsg.Data, &chatData); err != nil {
				log.Error().Err(err).Msg("Failed to parse chat command data")
				continue
			}

			if !chatData.Enable {
				cmd.ChatEnable(ctx, resource, cmdMsg)
			} else {
				cmd.ChatDisable(ctx, resource, cmdMsg)
			}
		} else if cmdMsg.Meta.Type == types.MsgTypeCmdBroadcast {
			cmd.BroadCast(ctx, resource, cmdMsg)
		}
	}
}
