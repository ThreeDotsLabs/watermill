package message_test

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
)

// addOutput is middleware that adds the message "extra(<payload>)" to what the handler returned.
func addOutput(h message.HandlerFunc) message.HandlerFunc {
	return func(msg *message.Message) ([]*message.Message, error) {
		produced, err := h(msg)
		if err != nil {
			return nil, err
		}
		extra, err := produce("extra")(msg)
		return append(produced, extra...), err
	}
}

// errorLogger records the errors the router logs.
type errorLogger struct {
	watermill.NopLogger

	lock   sync.Mutex
	errors []error
}

func (l *errorLogger) Error(_ string, err error, _ watermill.LogFields) {
	l.lock.Lock()
	defer l.lock.Unlock()
	l.errors = append(l.errors, err)
}

func (l *errorLogger) With(watermill.LogFields) watermill.LoggerAdapter { return l }

// takeOutputErrors forgets the recorded errors and returns how many were ErrOutputInNoPublisherHandler.
func (l *errorLogger) takeOutputErrors() int {
	l.lock.Lock()
	defer l.lock.Unlock()

	count := 0
	for _, err := range l.errors {
		if errors.Is(err, message.ErrOutputInNoPublisherHandler) {
			count++
		}
	}
	l.errors = nil
	return count
}

// Covers: "Handler and middleware output is published with a publisher, consumer handlers included" and "Publisher,
// publish topic and middleware with its state stay."
func TestMiddlewareOutput_is_published_for_a_consumer_handler_with_a_publisher(t *testing.T) {
	r := newRouter(t)
	r.AddMiddleware(addOutput)
	publisher := &recordingPublisher{}
	require.NoError(t, r.RegisterHandler("producer", produce("producer")))
	require.NoError(t, r.RegisterConsumerHandler("consumer", ignore))

	bound, switched := newFeed(), newFeed()
	addSubscription(t, r, "bound", bound, publisher, "consumer")
	addSubscription(t, r, "switched", switched, publisher, "producer")
	run(t, r)

	bound.process(t, "1")
	switched.process(t, "2")
	require.NoError(t, r.SetSubscriptionHandler("switched", "consumer"))
	switched.process(t, "3")

	assert.Equal(t, []string{"out:extra(1)", "out:producer(2)", "out:extra(2)", "out:extra(3)"}, publisher.all())
}

// Covers: "AddHandler accepts a nil Publisher." and "Handler and middleware output ... otherwise output nacks the
// message, logging ErrOutputInNoPublisherHandler."
func TestMiddlewareOutput_is_refused_without_a_publisher(t *testing.T) {
	for _, decorated := range []bool{false, true} {
		t.Run(fmt.Sprintf("decorated=%t", decorated), func(t *testing.T) {
			logger := &errorLogger{}
			r, err := message.NewRouter(message.RouterConfig{CloseTimeout: waitLimit}, logger)
			require.NoError(t, err)
			r.AddMiddleware(addOutput)
			require.NoError(t, r.RegisterConsumerHandler("consumer", ignore))

			type subscription struct {
				id string
				in *feed
			}
			subscriptions := []subscription{{"added_consumer", newFeed()}, {"subscription", newFeed()}, {"added", newFeed()}}
			r.AddConsumerHandler("added_consumer", "in", subscriptions[0].in, ignore)
			addSubscription(t, r, "subscription", subscriptions[1].in, nil, "consumer")
			r.AddHandler("added", "in", subscriptions[2].in, "", nil, produce("added"))
			require.NoError(t, r.SetSubscriptionHandler("added", "consumer"))
			if decorated {
				r.AddPublisherDecorators(message.MessageTransformPublisherDecorator(func(*message.Message) {}))
			}
			run(t, r)

			for _, f := range subscriptions {
				logger.takeOutputErrors()
				msg := f.in.send(t, "1")
				select {
				case <-msg.Nacked():
				case <-msg.Acked():
					require.FailNow(t, "message acked although its output was not published", f.id)
				case <-time.After(waitLimit):
					require.FailNow(t, "message not processed", f.id)
				}
				assert.Positive(t, logger.takeOutputErrors(), "%s does not report ErrOutputInNoPublisherHandler", f.id)
			}
		})
	}
}
