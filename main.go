package main

import (
	"context"
	"fmt"
	"net/http"

	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
)

type Hub struct {
	clients    map[*Client]bool
	broadcast  chan Message
	register   chan *Client
	unregister chan *Client
	rdb        *redis.Client
}

type Client struct {
	socket *websocket.Conn
	send   chan []byte
	hubRef *Hub
}

type Message struct {
	Username string `json:"username"`
	Content  string `json:"message"`
}

func (c *Client) Read() {
	for {
		var msg Message
		err := c.socket.ReadJSON(&msg)
		if err != nil {
			fmt.Println("error reading message:", err)
			break
		}

		c.hubRef.broadcast <- msg

	}

	// unregister when the client disconnects
	c.hubRef.unregister <- c
	// close send channel to unblock for writing
	close(c.send)
	c.socket.Close()
}

func (c *Client) Write() {
	for {
		msg, ok := <-c.send
		if !ok {
			fmt.Println("channel is closed")
			break
		}

		if err := c.socket.WriteJSON(msg); err != nil {
			fmt.Println("error writing  messages:", err)
			break
		}
	}
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

func wsHandler(w http.ResponseWriter, r *http.Request, hub *Hub) {
	// upgrade to websocket
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		fmt.Println("errror upgrading connection: ", err)
	}

	client := &Client{
		socket: conn,
		send:   make(chan []byte),
		hubRef: hub,
	}

	hub.register <- client

	go client.Read()
	go client.Write()
}

func (h *Hub) Start() {
	ctx := context.Background()
	for {
		select {
		case client := <-h.register:
			lastFifty, err := h.rdb.LRange(ctx, "chat:messages", 0, 49).Result()
			if err != nil {
				fmt.Println("Error getting last fifty:", err)
			}

			h.clients[client] = true

			for _, msg := range lastFifty {
				client.send <- []byte(msg)
			}
		case client := <-h.unregister:
			delete(h.clients, client)
		case message := <-h.broadcast:
			h.rdb.RPush(ctx, "chat:messages", message)
			for eachClient := range h.clients {
				eachClient.send <- []byte(message.Content)
			}
		}
	}
}

func main() {
	// redis stuff

	rdb := redis.NewClient(&redis.Options{
		Addr:     "localhost:6379",
		Password: "",
		DB:       0,
	})

	ctx := context.Background()

	err := rdb.Ping(ctx).Err()
	if err != nil {
		fmt.Println("Failed to connect to redis:", err)
	}

	hub := &Hub{
		clients:    make(map[*Client]bool),
		broadcast:  make(chan Message),
		register:   make(chan *Client),
		unregister: make(chan *Client),
		rdb:        rdb,
	}

	go hub.Start()

	http.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		wsHandler(w, r, hub)
	})

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, "index.html")
	})

	fmt.Println("Started web server")
	http.ListenAndServe(":8080", nil)
}
