package messaging

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

type Client struct{ sqs *sqs.Client }

func New(ctx context.Context, endpoint string) (*Client, error) {
	cfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion("us-east-1"),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")),
		config.WithBaseEndpoint(endpoint),
	)
	if err != nil {
		return nil, err
	}
	return &Client{sqs: sqs.NewFromConfig(cfg)}, nil
}

func (c *Client) EnsureQueue(ctx context.Context, name string) (string, error) {
	out, err := c.sqs.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(name)})
	if err != nil {
		return "", err
	}
	return aws.ToString(out.QueueUrl), nil
}

func (c *Client) Send(ctx context.Context, queueURL string, value any) error {
	body, err := json.Marshal(value)
	if err != nil {
		return err
	}
	_, err = c.sqs.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: aws.String(queueURL), MessageBody: aws.String(string(body))})
	return err
}

// ReceiveJSON waits briefly for one message and deletes it only after decoding.
func (c *Client) ReceiveJSON(ctx context.Context, queueURL string, value any) (bool, error) {
	out, err := c.sqs.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{QueueUrl: aws.String(queueURL), MaxNumberOfMessages: 1, WaitTimeSeconds: 10, VisibilityTimeout: 15})
	if err != nil {
		return false, err
	}
	if len(out.Messages) == 0 {
		return false, nil
	}
	message := out.Messages[0]
	if err := json.Unmarshal([]byte(aws.ToString(message.Body)), value); err != nil {
		return false, fmt.Errorf("decode SQS message: %w", err)
	}
	_, err = c.sqs.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: aws.String(queueURL), ReceiptHandle: message.ReceiptHandle})
	return err == nil, err
}
