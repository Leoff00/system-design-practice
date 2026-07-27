package main

import (
	"hotels-saga/internal/worker"
	"log"
)

func main() {
	log.Fatal(worker.Run(worker.Config{Service: "flight", Table: "flights_reserve", DetailColumn: "flight_number", QueueName: "flight-commands"}))
}
