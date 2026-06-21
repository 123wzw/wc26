package handlers

import (
	"encoding/json"
	"log"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type Annotation map[string]interface{}

type WSMessage struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data,omitempty"`
}

func (a Annotation) ID() string {
	if id, ok := a["id"].(string); ok {
		return id
	}
	return ""
}

func (a Annotation) SetID(id string) {
	a["id"] = id
}

func (a Annotation) Owner() string {
	if o, ok := a["owner"].(string); ok {
		return o
	}
	return ""
}

func (a Annotation) SetOwner(owner string) {
	a["owner"] = owner
}

type Client struct {
	ID       string
	Username string
	RoomID   string
	Conn     *websocket.Conn
	Send     chan []byte
	Hub      *Hub
}

type Hub struct {
	rooms map[string]*Room
	mu    sync.RWMutex
}

type Room struct {
	ID          string
	Clients     map[string]*Client
	Annotations []Annotation
	mu          sync.RWMutex
}

func NewHub() *Hub {
	return &Hub{
		rooms: make(map[string]*Room),
	}
}

func (h *Hub) GetOrCreateRoom(id string) *Room {
	h.mu.Lock()
	defer h.mu.Unlock()
	if r, ok := h.rooms[id]; ok {
		return r
	}
	r := &Room{
		ID:          id,
		Clients:     make(map[string]*Client),
		Annotations: []Annotation{},
	}
	h.rooms[id] = r
	return r
}

func (h *Hub) RemoveClient(c *Client) {
	h.mu.RLock()
	r, ok := h.rooms[c.RoomID]
	h.mu.RUnlock()
	if !ok {
		return
	}

	r.mu.Lock()
	delete(r.Clients, c.ID)
	clientCount := len(r.Clients)
	r.mu.Unlock()

	close(c.Send)

	if clientCount == 0 {
		h.mu.Lock()
		delete(h.rooms, c.RoomID)
		h.mu.Unlock()
	} else {
		r.broadcastUserList()
	}
}

func (r *Room) AddClient(c *Client) {
	r.mu.Lock()
	r.Clients[c.ID] = c
	r.mu.Unlock()

	initMsg, _ := json.Marshal(WSMessage{
		Type: "init",
		Data: mustJSON(map[string]interface{}{
			"annotations": r.GetAnnotations(),
			"users":       r.GetUserList(),
			"yourId":      c.ID,
		}),
	})
	c.Send <- initMsg

	r.broadcastUserList()
}

func (r *Room) GetAnnotations() []Annotation {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Annotation, len(r.Annotations))
	copy(out, r.Annotations)
	return out
}

func (r *Room) GetUserList() []map[string]interface{} {
	r.mu.RLock()
	defer r.mu.RUnlock()
	users := make([]map[string]interface{}, 0, len(r.Clients))
	for _, c := range r.Clients {
		users = append(users, map[string]interface{}{
			"id":       c.ID,
			"username": c.Username,
		})
	}
	return users
}

func (r *Room) Broadcast(msg []byte, except *Client) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, c := range r.Clients {
		if except != nil && c.ID == except.ID {
			continue
		}
		select {
		case c.Send <- msg:
		default:
		}
	}
}

func (r *Room) broadcastUserList() {
	users := r.GetUserList()
	msg, _ := json.Marshal(WSMessage{
		Type: "users",
		Data: mustJSON(users),
	})
	r.Broadcast(msg, nil)
}

func (r *Room) AddAnnotation(a Annotation) {
	r.mu.Lock()
	r.Annotations = append(r.Annotations, a)
	r.mu.Unlock()
}

func (r *Room) RemoveAnnotation(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, a := range r.Annotations {
		if a.ID() == id {
			r.Annotations = append(r.Annotations[:i], r.Annotations[i+1:]...)
			return true
		}
	}
	return false
}

func (r *Room) ClearAnnotations(owner string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	kept := r.Annotations[:0]
	for _, a := range r.Annotations {
		if a.Owner() != owner {
			kept = append(kept, a)
		}
	}
	removed := len(r.Annotations) - len(kept)
	r.Annotations = kept
	return removed
}

func mustJSON(v interface{}) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}

func (c *Client) ReadPump() {
	defer func() {
		c.Hub.RemoveClient(c)
		c.Conn.Close()
	}()

	for {
		_, msgBytes, err := c.Conn.ReadMessage()
		if err != nil {
			break
		}

		var msg WSMessage
		if err := json.Unmarshal(msgBytes, &msg); err != nil {
			continue
		}

		r := c.Hub.GetOrCreateRoom(c.RoomID)

		switch msg.Type {
		case "annotation.add":
			var ann Annotation
			if err := json.Unmarshal(msg.Data, &ann); err != nil {
				continue
			}
			if ann.ID() == "" {
				ann.SetID("ann_" + randID(10))
			}
			ann["author"] = c.Username
			ann["authorId"] = c.ID
			ann["createdAt"] = time.Now().UnixNano() / 1e6
			r.AddAnnotation(ann)

			resp, _ := json.Marshal(WSMessage{
				Type: "annotation.add",
				Data: mustJSON(ann),
			})
			r.Broadcast(resp, nil)

		case "annotation.remove":
			var data struct {
				ID string `json:"id"`
			}
			if err := json.Unmarshal(msg.Data, &data); err != nil {
				continue
			}
			if r.RemoveAnnotation(data.ID) {
				resp, _ := json.Marshal(WSMessage{
					Type: "annotation.remove",
					Data: mustJSON(map[string]string{"id": data.ID}),
				})
				r.Broadcast(resp, nil)
			}

		case "annotation.clear":
			removed := r.ClearAnnotations(c.ID)
			if removed > 0 {
				resp, _ := json.Marshal(WSMessage{
					Type: "annotation.clear",
					Data: mustJSON(map[string]interface{}{"userId": c.ID, "count": removed}),
				})
				r.Broadcast(resp, nil)
			}

		case "cursor":
			var cursorData map[string]interface{}
			if err := json.Unmarshal(msg.Data, &cursorData); err != nil {
				continue
			}
			cursorData["userId"] = c.ID
			cursorData["username"] = c.Username
			resp, _ := json.Marshal(WSMessage{
				Type: "cursor",
				Data: mustJSON(cursorData),
			})
			r.Broadcast(resp, c)

		default:
			log.Printf("unknown ws message type: %s", msg.Type)
		}
	}
}

func (c *Client) WritePump() {
	defer func() {
		c.Conn.Close()
	}()

	for msg := range c.Send {
		if err := c.Conn.WriteMessage(websocket.TextMessage, msg); err != nil {
			break
		}
	}
}
