package main

import (
	"hotels-saga/internal/worker"
	"log"
)

func main() {
	log.Fatal(worker.Run(worker.Config{Service: "hotel", Table: "hotels", DetailColumn: "hotel_name", QueueName: "hotel-commands"}))
}
