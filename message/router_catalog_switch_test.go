package message_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ThreeDotsLabs/watermill/message"
)

// Covers: "AddSubscription starts like AddHandler: with Run, or RunHandlers once running."
func TestSubscriptionHandler_subscription_starts_when_an_added_handler_would(t *testing.T) {
	r := newRouter(t)
	publisher := &recordingPublisher{}
	require.NoError(t, r.RegisterHandler("a", produce("a")))

	first, second := newFeed(), newFeed()
	firstHandler := addSubscription(t, r, "first", first, publisher, "a")
	assert.Zero(t, first.timesSubscribed(), "not subscribed before Run")
	run(t, r)
	wait(t, firstHandler.Started(), "the first subscription to start")
	first.process(t, "1")

	secondHandler := addSubscription(t, r, "second", second, publisher, "a")
	select {
	case <-secondHandler.Started():
		require.FailNow(t, "a subscription added to a running router starts with RunHandlers")
	default:
	}
	assert.Zero(t, second.timesSubscribed())

	require.NoError(t, r.RunHandlers(context.Background()))
	wait(t, secondHandler.Started(), "the second subscription to start")
	second.process(t, "2")

	assert.Equal(t, []string{"out:a(1)", "out:a(2)"}, publisher.all())
}

// Covers: "Switching never waits for startup"
func TestSubscriptionHandler_switch_before_the_subscription_starts(t *testing.T) {
	r := newRouter(t)
	publisher := &recordingPublisher{}
	require.NoError(t, r.RegisterHandler("a", produce("a")))
	require.NoError(t, r.RegisterHandler("b", produce("b")))

	subscription, added, late, later := newFeed(), newFeed(), newFeed(), newFeed()
	addSubscription(t, r, "subscription", subscription, publisher, "a")
	r.AddHandler("added", "in", added, "out", publisher, produce("added"))
	require.NoError(t, r.SetSubscriptionHandler("subscription", "b"))
	require.NoError(t, r.SetSubscriptionHandler("added", "b"))
	run(t, r)

	addSubscription(t, r, "late", late, publisher, "a")
	require.NoError(t, r.SetSubscriptionHandler("late", "b"))
	addSubscription(t, r, "later", later, publisher, "a")
	require.NoError(t, r.SetSubscriptionsHandler([]string{"later"}, "b"))
	require.NoError(t, r.RunHandlers(context.Background()))

	subscription.process(t, "1")
	added.process(t, "2")
	late.process(t, "3")
	later.process(t, "4")
	assert.Equal(t, []string{"out:b(1)", "out:b(2)", "out:b(3)", "out:b(4)"}, publisher.all())
}

// Covers: "Users want to switch a subscription's handler without restarting it" and "Messages entering middleware after
// a switch returns use the new handler"
func TestSubscriptionHandler_switch_applies_to_the_next_delivered_message(t *testing.T) {
	r := newRouter(t)
	publisher := &recordingPublisher{}
	calls := &log{}
	require.NoError(t, r.RegisterHandler("a", produce("a")))
	require.NoError(t, r.RegisterHandler("b", produce("b")))
	require.NoError(t, r.RegisterConsumerHandler("consumer", consume(calls, "consumer")))

	subscription, added, addedConsumer, other := newFeed(), newFeed(), newFeed(), newFeed()
	handlers := []*message.Handler{
		addSubscription(t, r, "subscription", subscription, publisher, "a"),
		r.AddHandler("added", "in", added, "added_out", publisher, produce("added")),
		r.AddConsumerHandler("added_consumer", "in", addedConsumer, consume(calls, "added_consumer")),
		addSubscription(t, r, "other", other, publisher, "a"),
	}
	run(t, r)

	subscription.process(t, "0")
	require.Equal(t, []string{"out:a(0)"}, publisher.all())

	expected := []string{"out:a(0)"}
	for i := 0; i < 50; i++ {
		for _, name := range []string{"b", "a"} {
			require.NoError(t, r.SetSubscriptionHandler("subscription", name))
			subscription.process(t, "1")
			expected = append(expected, "out:"+name+"(1)")
		}
	}
	require.Equal(t, expected, publisher.all())

	// Each kind of subscription can be switched, and back to the handler it was added with.
	require.NoError(t, r.SetSubscriptionHandler("subscription", "added"))
	subscription.process(t, "2")
	require.NoError(t, r.SetSubscriptionHandler("added", "b"))
	added.process(t, "3")
	require.NoError(t, r.SetSubscriptionHandler("added", "added"))
	added.process(t, "4")
	other.process(t, "5")
	require.Equal(t, append(expected, "out:added(2)", "added_out:b(3)", "added_out:added(4)", "out:a(5)"), publisher.all())

	require.NoError(t, r.SetSubscriptionHandler("added_consumer", "consumer"))
	addedConsumer.process(t, "6")
	require.NoError(t, r.SetSubscriptionHandler("added_consumer", "added_consumer"))
	addedConsumer.process(t, "7")
	require.Equal(t, []string{"consumer(6)", "added_consumer(7)"}, calls.all())

	for i, f := range []*feed{subscription, added, addedConsumer, other} {
		assert.Equal(t, 1, f.timesSubscribed(), "subscription %d is not reopened", i)
		assert.False(t, f.isClosed(), "subscriber %d is not closed", i)
		select {
		case <-handlers[i].Stopped():
			assert.Fail(t, "the subscription stopped", "subscription %d", i)
		default:
		}
	}
}

// Covers: "Publisher, publish topic and middleware with its state stay." A consumer handler in between does not take
// the publisher away.
func TestSubscriptionHandler_switch_keeps_the_publisher_and_publish_topic(t *testing.T) {
	r := newRouter(t)
	ownPublisher, otherPublisher := &recordingPublisher{}, &recordingPublisher{}
	require.NoError(t, r.RegisterHandler("a", produce("a")))
	require.NoError(t, r.RegisterConsumerHandler("consumer", ignore))
	r.AddHandler("other", "in", newFeed(), "other_out", otherPublisher, produce("other"))
	in := newFeed()
	addSubscription(t, r, "subscription", in, ownPublisher, "a")
	run(t, r)

	in.process(t, "1")
	require.NoError(t, r.SetSubscriptionHandler("subscription", "other"))
	in.process(t, "2")
	require.NoError(t, r.SetSubscriptionHandler("subscription", "consumer"))
	in.process(t, "3")
	require.NoError(t, r.SetSubscriptionHandler("subscription", "a"))
	in.process(t, "4")

	assert.Equal(t, []string{"out:a(1)", "out:other(2)", "out:a(4)"}, ownPublisher.all())
	assert.Empty(t, otherPublisher.all())
}

// Covers: "Switching never waits for startup, processing or shutdown."
func TestSubscriptionHandler_switch_does_not_wait_for_messages_in_flight(t *testing.T) {
	r := newRouter(t)
	publisher := &recordingPublisher{}
	started, release := make(chan struct{}), make(chan struct{})
	require.NoError(t, r.RegisterHandler("slow", func(msg *message.Message) ([]*message.Message, error) {
		close(started)
		<-release
		return produce("slow")(msg)
	}))
	require.NoError(t, r.RegisterHandler("b", produce("b")))
	in := newFeed()
	addSubscription(t, r, "subscription", in, publisher, "slow")
	run(t, r)

	slow := in.send(t, "1")
	wait(t, started, "the slow handler to start")

	switched := make(chan error, 1)
	returned := make(chan struct{})
	go func() {
		switched <- r.SetSubscriptionHandler("subscription", "b")
		close(returned)
	}()
	wait(t, returned, "SetSubscriptionHandler to return while a message is in flight")
	require.NoError(t, <-switched)

	in.process(t, "2")
	assert.Equal(t, []string{"out:b(2)"}, publisher.all(), "the new handler works while the old one is still running")

	close(release)
	waitAcked(t, slow)
	assert.Equal(t, []string{"out:b(2)", "out:slow(1)"}, publisher.all())
}

// Covers: "Each message keeps its handler throughout processing; HandlerNameFromCtx reports its name". Middleware can
// add to a message's context or give it a new one, and the message still keeps its handler.
func TestSubscriptionHandler_messages_in_middleware_keep_their_handler(t *testing.T) {
	t.Run("middleware adds to the context", func(t *testing.T) { testMessagesInMiddlewareKeepTheirHandler(t, false) })
	t.Run("middleware replaces the context", func(t *testing.T) { testMessagesInMiddlewareKeepTheirHandler(t, true) })
}

func testMessagesInMiddlewareKeepTheirHandler(t *testing.T, replaceContext bool) {
	type ctxKey struct{}

	r := newRouter(t)
	names := map[string]*log{"1": {}, "2": {}}
	entered := map[string]chan struct{}{"1": make(chan struct{}), "2": make(chan struct{})}
	proceed := map[string]chan struct{}{"1": make(chan struct{}), "2": make(chan struct{})}
	retried := map[string]chan struct{}{"1": make(chan struct{}), "2": make(chan struct{})}
	finish := map[string]chan struct{}{"1": make(chan struct{}), "2": make(chan struct{})}

	setContext := func(msg *message.Message) {
		parent := msg.Context()
		if replaceContext {
			parent = context.Background()
		}
		msg.SetContext(context.WithValue(parent, ctxKey{}, "value"))
	}

	// Holds each message before its first attempt and again between two attempts. Once middleware replaces the context,
	// the name HandlerNameFromCtx gives is up to the router, so it is noted only when the middleware adds to the context.
	r.AddMiddleware(func(h message.HandlerFunc) message.HandlerFunc {
		return func(msg *message.Message) ([]*message.Message, error) {
			payload := string(msg.Payload)
			note := func(where string) {
				if where == "before" || !replaceContext {
					names[payload].add(where + ":" + message.HandlerNameFromCtx(msg.Context()))
				}
			}

			note("before")
			close(entered[payload])
			<-proceed[payload]
			setContext(msg)
			if _, err := h(msg); err != nil {
				return nil, err
			}
			note("between")
			close(retried[payload])
			<-finish[payload]
			setContext(msg)
			produced, err := h(msg)
			note("after")
			return produced, err
		}
	})

	handler := func(name string) message.NoPublishHandlerFunc {
		return func(msg *message.Message) error {
			if replaceContext {
				names[string(msg.Payload)].add(name)
			} else {
				names[string(msg.Payload)].add(name + ":" + message.HandlerNameFromCtx(msg.Context()))
			}
			return nil
		}
	}
	require.NoError(t, r.RegisterConsumerHandler("a", handler("a")))
	require.NoError(t, r.RegisterConsumerHandler("b", handler("b")))
	require.NoError(t, r.RegisterConsumerHandler("c", handler("c")))
	in := newFeed()
	addSubscription(t, r, "subscription", in, nil, "a")
	run(t, r)

	first := in.send(t, "1")
	wait(t, entered["1"], "the first message to enter the middleware")
	require.NoError(t, r.SetSubscriptionHandler("subscription", "b"))
	second := in.send(t, "2")
	wait(t, entered["2"], "the second message to enter the middleware")
	require.NoError(t, r.SetSubscriptionHandler("subscription", "c"))

	// Both messages are in the middleware at once, each with its own handler.
	close(proceed["2"])
	wait(t, retried["2"], "the first attempt of the second message")
	close(proceed["1"])
	wait(t, retried["1"], "the first attempt of the first message")
	require.NoError(t, r.SetSubscriptionHandler("subscription", "a"))
	close(finish["1"])
	close(finish["2"])
	waitAcked(t, first)
	waitAcked(t, second)

	if replaceContext {
		// The function that runs on each attempt after the new context.
		assert.Equal(t, []string{"before:a", "a", "a"}, names["1"].all())
		assert.Equal(t, []string{"before:b", "b", "b"}, names["2"].all())
	} else {
		assert.Equal(t, []string{"before:a", "a:a", "between:a", "a:a", "after:a"}, names["1"].all())
		assert.Equal(t, []string{"before:b", "b:b", "between:b", "b:b", "after:b"}, names["2"].all())
	}
}

// Covers: "Publisher, publish topic and middleware with its state stay."
func TestSubscriptionHandler_switch_keeps_middleware_and_its_state(t *testing.T) {
	r := newRouter(t)
	calls := &log{}
	built := &log{}

	// The count lives in the middleware instance, so a rebuilt or second instance starts again at 1.
	counting := func(label string) message.HandlerMiddleware {
		return func(h message.HandlerFunc) message.HandlerFunc {
			built.add(label)
			count := 0
			return func(msg *message.Message) ([]*message.Message, error) {
				count++
				calls.add(fmt.Sprintf("%s %d", label, count))
				return h(msg)
			}
		}
	}

	require.NoError(t, r.RegisterConsumerHandler("a", consume(calls, "a")))
	require.NoError(t, r.RegisterConsumerHandler("b", consume(calls, "b")))
	in := newFeed()
	h := addSubscription(t, r, "subscription", in, nil, "a")
	r.AddMiddleware(counting("router"))
	h.AddMiddleware(counting("subscription"))
	run(t, r)

	in.process(t, "x")
	builtBefore := built.all()
	require.NoError(t, r.SetSubscriptionHandler("subscription", "b"))
	in.process(t, "y")
	require.NoError(t, r.SetSubscriptionHandler("subscription", "a"))
	in.process(t, "z")

	assert.Equal(t, []string{
		"router 1", "subscription 1", "a(x)",
		"router 2", "subscription 2", "b(y)",
		"router 3", "subscription 3", "a(z)",
	}, calls.all())
	assert.Equal(t, builtBefore, built.all(), "switching does not build the middleware again")
}

// Covers: "HandlerNameFromCtx reports its name, also on messages it returns."
func TestSubscriptionHandler_context_reports_the_chosen_handler(t *testing.T) {
	r := newRouter(t)
	names := &log{}
	note := func(msg *message.Message) error {
		names.add("handler:" + message.HandlerNameFromCtx(msg.Context()))
		return nil
	}
	r.AddMiddleware(func(h message.HandlerFunc) message.HandlerFunc {
		return func(msg *message.Message) ([]*message.Message, error) {
			names.add("middleware:" + message.HandlerNameFromCtx(msg.Context()))
			return h(msg)
		}
	})
	require.NoError(t, r.RegisterConsumerHandler("a", note))
	subscription, added := newFeed(), newFeed()
	addSubscription(t, r, "subscription", subscription, nil, "a")
	r.AddConsumerHandler("added", "in", added, note)
	run(t, r)

	subscription.process(t, "1")
	added.process(t, "2")
	require.NoError(t, r.SetSubscriptionHandler("subscription", "added"))
	require.NoError(t, r.SetSubscriptionHandler("added", "a"))
	subscription.process(t, "3")
	added.process(t, "4")

	assert.Equal(t, []string{
		"middleware:a", "handler:a",
		"middleware:added", "handler:added",
		"middleware:added", "handler:added",
		"middleware:a", "handler:a",
	}, names.all())
}
