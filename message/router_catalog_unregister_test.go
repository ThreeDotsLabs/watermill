package message_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ThreeDotsLabs/watermill/message"
)

// Covers: "UnregisterHandler removes any entry, returning ErrUnknownHandler for a missing name and ErrHandlerInUse
// while a subscription uses it." A removed name is free again, also the empty one.
func TestUnregisterHandler_removes_a_handler_no_subscription_uses(t *testing.T) {
	r := newRouter(t)
	require.NoError(t, r.RegisterHandler("producer", produce("producer")))
	require.NoError(t, r.RegisterConsumerHandler("consumer", ignore))
	require.NoError(t, r.RegisterConsumerHandler("", ignore))

	for _, name := range []string{"producer", "consumer", ""} {
		require.NoError(t, r.UnregisterHandler(name))
	}
	assert.Empty(t, catalogNames(r))

	_, err := r.AddSubscription("subscription", "in", newFeed(), "out", &recordingPublisher{}, "producer")
	assert.ErrorIs(t, err, message.ErrUnknownHandler)

	require.NoError(t, r.RegisterConsumerHandler("producer", ignore))
	assert.ElementsMatch(t, []string{"producer"}, catalogNames(r))
}

// Covers: "returning ErrUnknownHandler for a missing name" and "New errors match errors.Is."
func TestUnregisterHandler_returns_an_error_for_a_missing_name(t *testing.T) {
	r := newRouter(t)
	require.NoError(t, r.RegisterConsumerHandler("registered", ignore))

	assert.ErrorIs(t, r.UnregisterHandler("missing"), message.ErrUnknownHandler)
	assert.ErrorIs(t, r.UnregisterHandler(""), message.ErrUnknownHandler)

	require.NoError(t, r.UnregisterHandler("registered"))
	assert.ErrorIs(t, r.UnregisterHandler("registered"), message.ErrUnknownHandler)
}

// Covers: "ErrHandlerInUse while a subscription uses it" and "Failed calls, panics included, change nothing." A
// subscription uses its handler from AddSubscription on, before it starts too.
func TestUnregisterHandler_refuses_a_handler_a_subscription_uses(t *testing.T) {
	r := newRouter(t)
	publisher := &recordingPublisher{}
	in := newFeed()
	require.NoError(t, r.RegisterHandler("used", produce("used")))
	require.NoError(t, r.RegisterConsumerHandler("unused", ignore))
	addSubscription(t, r, "subscription", in, publisher, "used")

	assert.ErrorIs(t, r.UnregisterHandler("used"), message.ErrHandlerInUse)
	require.NoError(t, r.UnregisterHandler("unused"))

	run(t, r)
	assert.ErrorIs(t, r.UnregisterHandler("used"), message.ErrHandlerInUse)

	in.process(t, "1")
	assert.Equal(t, []string{"out:used(1)"}, publisher.all())
	assert.ElementsMatch(t, []string{"used"}, catalogNames(r))
	requireDuplicateName(t, r.RegisterConsumerHandler("used", ignore), "used")
}

// Covers: "ErrHandlerInUse while a subscription uses it". Each subscription that uses a handler keeps it in use until
// it switches to another one.
func TestUnregisterHandler_removes_a_handler_once_no_subscription_switches_to_it(t *testing.T) {
	r := newRouter(t)
	publisher := &recordingPublisher{}
	firstFeed, secondFeed := newFeed(), newFeed()
	require.NoError(t, r.RegisterHandler("a", produce("a")))
	require.NoError(t, r.RegisterHandler("b", produce("b")))
	addSubscription(t, r, "first", firstFeed, publisher, "a")
	addSubscription(t, r, "second", secondFeed, publisher, "b")
	run(t, r)

	require.NoError(t, r.SetSubscriptionHandler("second", "a"))
	assert.ErrorIs(t, r.UnregisterHandler("a"), message.ErrHandlerInUse)
	require.NoError(t, r.UnregisterHandler("b"))

	require.NoError(t, r.RegisterHandler("c", produce("c")))
	require.NoError(t, r.SetSubscriptionHandler("first", "c"))
	assert.ErrorIs(t, r.UnregisterHandler("a"), message.ErrHandlerInUse, "the second subscription still uses it")

	require.NoError(t, r.SetSubscriptionHandler("second", "c"))
	require.NoError(t, r.UnregisterHandler("a"))
	assert.ElementsMatch(t, []string{"c"}, catalogNames(r))

	firstFeed.process(t, "1")
	secondFeed.process(t, "2")
	assert.Equal(t, []string{"out:c(1)", "out:c(2)"}, publisher.all())
}

// Covers: "AddHandler and AddConsumerHandler use their name as catalog name and ID." and "ErrHandlerInUse while a
// subscription uses it". The subscription they add uses the handler until it switches to another one.
func TestUnregisterHandler_refuses_a_handler_added_with_its_subscription(t *testing.T) {
	methods := map[string]func(r *message.Router) *message.Handler{
		"AddHandler": func(r *message.Router) *message.Handler {
			return r.AddHandler("added", "in", newFeed(), "out", &recordingPublisher{}, produce("added"))
		},
		"AddConsumerHandler": func(r *message.Router) *message.Handler {
			return r.AddConsumerHandler("added", "in", newFeed(), ignore)
		},
	}

	for method, add := range methods {
		t.Run(method, func(t *testing.T) {
			r := newRouter(t)
			require.NoError(t, r.RegisterConsumerHandler("registered", ignore))
			add(r)

			assert.ErrorIs(t, r.UnregisterHandler("added"), message.ErrHandlerInUse)
			run(t, r)
			assert.ErrorIs(t, r.UnregisterHandler("added"), message.ErrHandlerInUse)
			assert.ElementsMatch(t, []string{"registered", "added"}, catalogNames(r))

			require.NoError(t, r.SetSubscriptionHandler("added", "registered"))
			require.NoError(t, r.UnregisterHandler("added"))
			assert.ElementsMatch(t, []string{"registered"}, catalogNames(r))
		})
	}
}

// Covers: "Once Stopped() closes, ... any catalog entry it created gone." A handler registered later under the name of
// a removed one was not created with the subscription.
func TestUnregisterHandler_stopping_keeps_a_handler_registered_again_under_the_same_name(t *testing.T) {
	r := newRouter(t)
	publisher := &recordingPublisher{}
	require.NoError(t, r.RegisterHandler("registered", produce("registered")))
	keepOpen(r)
	added := r.AddHandler("added", "in", newFeed(), "out", publisher, produce("added"))
	run(t, r)

	require.NoError(t, r.SetSubscriptionHandler("added", "registered"))
	require.NoError(t, r.UnregisterHandler("added"))
	require.NoError(t, r.RegisterHandler("added", produce("again")))

	stop(t, added)
	assert.ElementsMatch(t, []string{"registered", "added", "keep_open"}, catalogNames(r))
	produced, err := r.Handlers()["added"](message.NewMessage("", message.Payload("1")))
	require.NoError(t, err)
	require.Len(t, produced, 1)
	assert.Equal(t, "again(1)", string(produced[0].Payload))
}

// Covers: "Once Stopped() closes, the subscription's ID is reusable, its handler no longer in use".
func TestUnregisterHandler_removes_the_handler_of_a_stopped_subscription(t *testing.T) {
	r := newRouter(t)
	require.NoError(t, r.RegisterHandler("a", produce("a")))
	keepOpen(r)
	h := addSubscription(t, r, "subscription", newFeed(), &recordingPublisher{}, "a")
	run(t, r)

	assert.ErrorIs(t, r.UnregisterHandler("a"), message.ErrHandlerInUse)
	stop(t, h)
	require.NoError(t, r.UnregisterHandler("a"))
	assert.ElementsMatch(t, []string{"keep_open"}, catalogNames(r))
}
