package main

import (
	"log"
	"net/http"
	"pcview/handlers"

	"github.com/rs/cors"
)

func main() {
	server := handlers.NewServer()

	mux := http.NewServeMux()
	mux.HandleFunc("/api/upload", server.HandleUpload)
	mux.HandleFunc("/api/stream", server.HandleStream)
	mux.HandleFunc("/api/download", server.HandleDownload)
	mux.HandleFunc("/api/ws", server.HandleWS)
	mux.HandleFunc("/api/thumbnail/upload", server.HandleThumbnailUpload)
	mux.HandleFunc("/api/thumbnails", server.HandleThumbnailList)
	mux.HandleFunc("/api/thumbnail/", server.HandleThumbnailGet)

	fs := http.FileServer(http.Dir("./static"))
	mux.Handle("/", fs)

	c := cors.New(cors.Options{
		AllowedOrigins:   []string{"*"},
		AllowedMethods:   []string{"GET", "POST", "OPTIONS"},
		AllowedHeaders:   []string{"Content-Type"},
		AllowCredentials: true,
	})

	handler := c.Handler(mux)

	addr := ":8090"
	log.Printf("pcview server starting on %s", addr)
	log.Printf("open http://localhost%s in your browser", addr)
	if err := http.ListenAndServe(addr, handler); err != nil {
		log.Fatal(err)
	}
}
