package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"mini-kafka/internal/api"
	"mini-kafka/internal/broker"
)

func main() {
	b, err := broker.New("data", 24*time.Hour)
	if err != nil {
		log.Fatal(err)
	}

	srv := api.NewServer(b)

	httpSrv := &http.Server{
		Addr:    ":9092",
		Handler: srv.Routes(),
	}

	// Listen for Ctrl+C or kill signal in a background goroutine.
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig

		log.Println("shutting down...")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		httpSrv.Shutdown(ctx) // stop accepting new requests, drain in-flight ones
		b.Close()             // stop retention goroutine, close log files
	}()

	log.Println("broker listening on :9092")
	if err := httpSrv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
	log.Println("broker stopped")
}
