package sqsqueue

import (
	"context"
	"crypto/rand"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/go-hypercube/go-hypercube/queue"
	"github.com/stretchr/testify/require"
)

// TestLiveSQS uses only an explicitly configured emulator; it never loads AWS
// profiles, credentials, or endpoints from the ambient environment.
func TestLiveSQS(t *testing.T) {
	endpoint := os.Getenv("SQS_ENDPOINT")
	if endpoint == "" {
		t.Skip("set SQS_ENDPOINT for ElasticMQ integration")
	}
	client := awssqs.New(awssqs.Options{
		BaseEndpoint: aws.String(endpoint), Region: "us-east-1", RetryMaxAttempts: 1,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "dummy", SecretAccessKey: "dummy", Source: "integration-test"}, nil
		}),
	})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	readiness, stop := context.WithTimeout(ctx, 5*time.Second)
	_, err := client.ListQueues(readiness, &awssqs.ListQueuesInput{})
	stop()
	require.NoError(t, err, "SQS_ENDPOINT readiness")
	name := "hc-test-" + rand.Text()
	for _, queueName := range []string{name, name + "-dlq"} {
		created, err := client.CreateQueue(ctx, &awssqs.CreateQueueInput{QueueName: aws.String(queueName)})
		require.NoError(t, err)
		// Register each queue immediately so partial provisioning is also cleaned up.
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			_, err := client.DeleteQueue(cleanup, &awssqs.DeleteQueueInput{QueueUrl: created.QueueUrl})
			require.NoError(t, err, "delete owned queue")
		})
	}
	q := New(client, WithPollingTimeout(0), WithDefaultVisibilityTimeout(time.Minute))
	pop := func() *queue.Message {
		t.Helper()
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		tick := time.NewTicker(25 * time.Millisecond)
		defer tick.Stop()
		for {
			messages, err := q.Pop(ctx, name, 1)
			if err == nil {
				require.Len(t, messages, 1)
				return messages[0]
			}
			require.ErrorIs(t, err, queue.ErrEmpty)
			select {
			case <-tick.C:
			case <-timer.C:
				t.Fatal("delivery did not become visible")
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	input := &queue.Message{ID: "message", QueueName: name, PayloadEncoding: queue.PayloadEncoding(237), Payload: []byte("original"), VisibilityTimeout: time.Second}
	require.NoError(t, q.Push(ctx, input))
	first := pop()
	require.Equal(t, input.PayloadEncoding, first.PayloadEncoding)
	require.Equal(t, 1, first.Attempt)
	require.Equal(t, []byte("original"), first.Payload)
	require.NoError(t, q.ExtendVisibility(ctx, time.Minute, first))
	_, err = q.Pop(ctx, name, 1)
	require.ErrorIs(t, err, queue.ErrEmpty)
	// Shortening visibility lets SQS redeliver the same receipt under a new lease.
	require.NoError(t, q.ExtendVisibility(ctx, time.Second, first))
	second := pop()
	require.Equal(t, input.PayloadEncoding, second.PayloadEncoding)
	require.Equal(t, 2, second.Attempt)
	second.Payload = []byte("retry")
	second.Delay = time.Second
	require.NoError(t, q.Retry(ctx, second))
	retried := pop()
	require.Equal(t, input.PayloadEncoding, retried.PayloadEncoding)
	require.Equal(t, 3, retried.Attempt)
	require.Equal(t, []byte("retry"), retried.Payload)
	retried.Extra = []byte("failed")
	require.NoError(t, q.DeadLetter(ctx, retried))
	n, err := q.Redrive(ctx, name, 1)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	redriven := pop()
	require.Equal(t, input.PayloadEncoding, redriven.PayloadEncoding)
	require.Equal(t, 1, redriven.Attempt)
	require.Equal(t, []byte("failed"), redriven.Extra)
	require.NoError(t, q.Ack(ctx, redriven))
	_, err = q.Pop(ctx, name, 1)
	require.ErrorIs(t, err, queue.ErrEmpty)
}
