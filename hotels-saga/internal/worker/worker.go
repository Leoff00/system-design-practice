package worker

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hotels-saga/internal/contracts"
	"hotels-saga/internal/messaging"
)

type Config struct {
	Service      string
	Table        string
	DetailColumn string
	QueueName    string
}

func Run(cfg Config) error {
	ctx := context.Background()
	dbURL := os.Getenv("DATABASE_URL")
	endpoint := os.Getenv("SQS_ENDPOINT")
	if endpoint == "" {
		endpoint = "http://localhost:4566"
	}
	db, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.Ping(ctx); err != nil {
		return err
	}
	queue, err := messaging.New(ctx, endpoint)
	if err != nil {
		return err
	}
	commandURL, err := queue.EnsureQueue(ctx, cfg.QueueName)
	if err != nil {
		return err
	}
	replyURL, err := queue.EnsureQueue(ctx, "saga-replies")
	if err != nil {
		return err
	}
	log.Printf("%s service listening on %s", cfg.Service, cfg.QueueName)
	for {
		var command contracts.Command
		found, err := queue.ReceiveJSON(ctx, commandURL, &command)
		if err != nil {
			log.Printf("receive command: %v", err)
			time.Sleep(time.Second)
			continue
		}
		if !found {
			continue
		}
		reply := handle(ctx, db, cfg, command)
		if err := queue.Send(ctx, replyURL, reply); err != nil {
			log.Printf("send reply: %v", err)
		}
	}
}

func handle(ctx context.Context, db *pgxpool.Pool, cfg Config, command contracts.Command) contracts.Reply {
	reply := contracts.Reply{SagaID: command.SagaID, Service: cfg.Service, Action: command.Action}
	if command.Action == "reserve" && command.FailAt == cfg.Service {
		reply.Error = fmt.Sprintf("%s reservation rejected by requested failure", cfg.Service)
		return reply
	}
	var err error
	switch command.Action {
	case "reserve":
		query := fmt.Sprintf("INSERT INTO %s (saga_id, destination, %s, status) VALUES ($1, $2, $3, 'reserved') ON CONFLICT (saga_id) DO UPDATE SET status = 'reserved'", cfg.Table, cfg.DetailColumn)
		_, err = db.Exec(ctx, query, command.SagaID, command.Destination, command.Detail)
	case "compensate":
		query := fmt.Sprintf("UPDATE %s SET status = 'cancelled' WHERE saga_id = $1", cfg.Table)
		_, err = db.Exec(ctx, query, command.SagaID)
	default:
		err = fmt.Errorf("unknown action %q", command.Action)
	}
	if err != nil {
		reply.Error = err.Error()
		return reply
	}
	reply.Success = true
	return reply
}
