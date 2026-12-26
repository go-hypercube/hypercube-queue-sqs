package sqsqueue

import (
	"testing"

	"github.com/go-hypercube/go-hypercube/queue"
	"github.com/stretchr/testify/require"
)

func TestPayloadEncodingTransport(t *testing.T) {
	for n := 0; n < 256; n++ {
		msg := &queue.Message{ID: "id", QueueName: "jobs", Payload: []byte{0, 255}, PayloadEncoding: queue.PayloadEncoding(n)}
		body, err := encodeMessage(msg, 0, 0, "reservation")
		require.NoError(t, err)
		stored, err := decodeWire(body)
		require.NoError(t, err)
		delivered, _, err := deliveryFromWire(stored, 1)
		require.NoError(t, err)
		require.Equal(t, msg.PayloadEncoding, delivered.PayloadEncoding)
		require.Equal(t, msg.Payload, delivered.Payload)
	}
	_, err := decodeWire(`{"v":1}`)
	require.Error(t, err)
}
