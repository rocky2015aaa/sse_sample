package app

import (
	"encoding/json"
	"net/http"
	"sse/internal/chatroom"
	"sse/internal/types"
	"strings"
)

func (s *SSEServer) postChatMessageHandler(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	prefix := "/test/"
	if !strings.HasPrefix(path, prefix) {
		http.NotFound(w, r)
		return
	}

	room := path[len(prefix):]

	if room == "" {
		http.Error(w, "Room not specified", http.StatusBadRequest)
		return
	}
	var message types.Message
	if err := json.NewDecoder(r.Body).Decode(&message); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}
	msgId, _ := chatroom.GetNextMessageID(r.Context(), s.Resources.Rdb, room)
	message.Meta.Id = msgId
	channel := chatroom.GetChannel(room)
	msgBytes, err := json.Marshal(message)
	if err != nil {
		http.Error(w, "Failed to marshal message", http.StatusInternalServerError)
		return
	}

	err = s.Resources.Rdb.Publish(r.Context(), channel, string(msgBytes)).Err()
	if err != nil {
		http.Error(w, "Failed to publish message", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}
