package metrics_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/components/metrics"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/ThreeDotsLabs/watermill/message/router/middleware"
	"github.com/ThreeDotsLabs/watermill/pubsub/gochannel"
)

type poisonPublisher struct{ message.Publisher }

func TestPublisherMetrics_ConsumerHandler(t *testing.T) {
	logger := watermill.NopLogger{}
	pubSub := gochannel.NewGoChannel(gochannel.Config{
		BlockPublishUntilSubscriberAck: true,
		PreserveContext:                true,
	}, logger)

	registry := prometheus.NewRegistry()
	builder := metrics.NewPrometheusMetricsBuilder(registry, "", "")
	publisher, err := builder.DecoratePublisher(poisonPublisher{pubSub})
	require.NoError(t, err)
	poisonQueue, err := middleware.PoisonQueue(publisher, "poison")
	require.NoError(t, err)

	router, err := message.NewRouter(message.RouterConfig{}, logger)
	require.NoError(t, err)
	router.AddHandler("forward", "upstream", pubSub, "input", pubSub, message.PassthroughHandler)
	consumer := router.AddConsumerHandler("consumer", "input", pubSub, func(*message.Message) error {
		return errors.New("cannot process message")
	})
	consumer.AddMiddleware(poisonQueue)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- router.Run(ctx) }()
	select {
	case <-router.Running():
	case err := <-done:
		t.Fatalf("router stopped before starting: %v", err)
	}
	defer func() {
		require.NoError(t, router.Close())
		require.NoError(t, <-done)
	}()

	// The forwarded message already has the previous handler's publisher in its context.
	require.NoError(t, pubSub.Publish("input", message.NewMessage("direct", nil)))
	require.NoError(t, pubSub.Publish("upstream", message.NewMessage("forwarded", nil)))

	families, err := registry.Gather()
	require.NoError(t, err)
	require.Len(t, families, 1)
	require.Equal(t, "publish_time_seconds", families[0].GetName())
	require.Len(t, families[0].Metric, 1)
	metric := families[0].Metric[0]
	labels := prometheus.Labels{}
	for _, label := range metric.GetLabel() {
		labels[label.GetName()] = label.GetValue()
	}
	require.Equal(t, prometheus.Labels{
		"handler_name":   "consumer",
		"publisher_name": "metrics_test.poisonPublisher",
		"success":        "true",
	}, labels)
	require.Equal(t, uint64(2), metric.GetHistogram().GetSampleCount())
}
