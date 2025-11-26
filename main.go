package main

import (
	"fmt"
	"net/http"

	"github.com/gorilla/websocket"
)

type Hub struct {
	clients    map[*Client]bool
	broadcast  chan []byte
	register   chan *Client
	unregister chan *Client
}

type Client struct {
	socket *websocket.Conn
	send   chan []byte
	hubRef *Hub
}

func (c *Client) Read() {
	for {
		_, message, err := c.socket.ReadMessage()
		if err != nil {
			fmt.Println("error reading message:", err)
			break
		}

		c.hubRef.broadcast <- message

	}

	// unregister when teh client disconnects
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

		if err := c.socket.WriteMessage(websocket.TextMessage, msg); err != nil {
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
	for {
		select {
		case client := <-h.register:
			h.clients[client] = true
		case client := <-h.unregister:
			delete(h.clients, client)
		case message := <-h.broadcast:
			for eachClient := range h.clients {
				eachClient.send <- message
			}
		}
	}
}

func main() {
	hub := &Hub{
		clients:    make(map[*Client]bool),
		broadcast:  make(chan []byte),
		register:   make(chan *Client),
		unregister: make(chan *Client),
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
