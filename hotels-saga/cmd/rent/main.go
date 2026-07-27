package main

import (
	"hotels-saga/internal/worker"
	"log"
)

func main() {
	log.Fatal(worker.Run(worker.Config{Service: "rent", Table: "rents", DetailColumn: "car_type", QueueName: "rent-commands"}))
}
