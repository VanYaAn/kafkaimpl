package main

import (
	"context"
	"fmt"
	"net/http"
	"wb/internal/cache"
	"wb/internal/config"
	"wb/internal/handler"
	"wb/internal/logger"
	"wb/internal/service"
	"wb/internal/storage"

	"github.com/gorilla/mux"
)

func main() {
	ctx := context.Background()
	cfg, err := config.LoadConfig()
	if err != nil {
		fmt.Errorf("error loading config: %v", err)
	}
	fmt.Printf("Config loaded\n")

	logger, err := logger.NewLogger(cfg.Logger.Level)
	if err != nil {
		fmt.Errorf("error creating logger: %v", err)
	}
	fmt.Printf("Logger created with level: %s\n", logger.Level())

	if err != nil {
		logger.Errorf("error connecting to database: %v", err)
		return
	}
	storage := storage.New(ctx, cfg.Database.Port, cfg.Database.Username, cfg.Database.Host, cfg.Database.Name, cfg.Database.Password)
	if storage == nil {
		logger.Errorf("error creating storage: %v", err)
		return
	}
	defer storage.Database.Close()

	cache := cache.NewInMemoryCache()
	if cache == nil {
		logger.Errorf("error creating in-memory cache")
		return
	}
	service := service.NewService(logger, storage, cache)

	if service == nil {
		logger.Errorf("error creating service")
		return
	}
	err = service.StartCache(ctx)
	if err != nil {
		logger.Errorf("error starting cache: %v", err)
		return
	}
	go func() {
		service.ReadingMessages(ctx)
	}()
	if err != nil {
		logger.Errorf("error reading messages: %v", err)
		return
	}
	h := handler.NewHandler(service)
	if h == nil {
		logger.Errorf("error creating handler")
		return
	}

	r := mux.NewRouter()

	r.HandleFunc("/orders/{id}", h.GetOrderHandler).Methods("GET")
	r.PathPrefix("/").Handler(http.FileServer(http.Dir("./static")))
	fmt.Println("Service initialized successfully")

	fmt.Println(service)
	if err = service.ListenAndServe(r); err != nil {
		logger.Errorf("error starting server: %v", err)
		return
	}
}
