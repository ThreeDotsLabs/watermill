package message_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ThreeDotsLabs/watermill/message"
)

// Covers: "otherwise all in one step" and "Messages entering middleware after a switch returns use the new handler."
// Subscriptions that aren't listed keep their handler.
func TestSubscriptionsHandler_switches_every_listed_subscription(t *testing.T) {
	r := newRouter(t)
	publisher := &recordingPublisher{}
	require.NoError(t, r.RegisterHandler("a", produce("a")))
	require.NoError(t, r.RegisterHandler("b", produce("b")))

	first, second, added, unlisted := newFeed(), newFeed(), newFeed(), newFeed()
	addSubscription(t, r, "first", first, publisher, "a")
	addSubscription(t, r, "second", second, publisher, "a")
	r.AddHandler("added", "in", added, "out", publisher, produce("added"))
	addSubscription(t, r, "unlisted", unlisted, publisher, "a")
	run(t, r)

	require.NoError(t, r.SetSubscriptionsHandler([]string{"first", "second", "added"}, "b"))

	first.process(t, "1")
	second.process(t, "2")
	added.process(t, "3")
	unlisted.process(t, "4")
	assert.Equal(t, []string{"out:b(1)", "out:b(2)", "out:b(3)", "out:a(4)"}, publisher.all())
}

// Covers: "if one fails, it returns SetSubscriptionHandler's error and switches none" and "New errors match errors.Is."
func TestSubscriptionsHandler_switches_none_when_one_cannot_switch(t *testing.T) {
	for _, tc := range []struct {
		name        string
		ids         []string
		handlerName string
		expected    error
	}{
		{"missing subscription", []string{"first", "missing", "second"}, "b", message.ErrUnknownSubscription},
		{"unknown handler", []string{"first", "second"}, "missing", message.ErrUnknownHandler},
		{"no publisher", []string{"first", "consumer", "second"}, "b", message.ErrPublisherRequired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRouter(t)
			publisher := &recordingPublisher{}
			calls := &log{}
			require.NoError(t, r.RegisterHandler("a", produce("a")))
			require.NoError(t, r.RegisterHandler("b", produce("b")))
			require.NoError(t, r.RegisterConsumerHandler("consumer handler", consume(calls, "consumer")))

			first, second, consumer := newFeed(), newFeed(), newFeed()
			addSubscription(t, r, "first", first, publisher, "a")
			addSubscription(t, r, "second", second, publisher, "a")
			addSubscription(t, r, "consumer", consumer, nil, "consumer handler")
			run(t, r)

			err := r.SetSubscriptionsHandler(tc.ids, tc.handlerName)
			assert.ErrorIs(t, err, tc.expected)

			first.process(t, "1")
			second.process(t, "2")
			consumer.process(t, "3")
			assert.Equal(t, []string{"out:a(1)", "out:a(2)"}, publisher.all(), "no subscription was switched")
			assert.Equal(t, []string{"consumer(3)"}, calls.all(), "no subscription was switched")

			assert.NoError(t, r.UnregisterHandler("b"), "no subscription uses the handler it would switch to")
		})
	}
}

// Covers: "SetSubscriptionsHandler checks IDs in order; if one fails, it returns SetSubscriptionHandler's error". The
// error is the one of the first listed subscription that can't switch.
func TestSubscriptionsHandler_returns_the_error_of_the_first_subscription_that_cannot_switch(t *testing.T) {
	r := newRouter(t)
	require.NoError(t, r.RegisterHandler("publishing", produce("publishing")))
	require.NoError(t, r.RegisterConsumerHandler("consumer handler", ignore))
	addSubscription(t, r, "consumer", newFeed(), nil, "consumer handler")
	run(t, r)

	err := r.SetSubscriptionsHandler([]string{"consumer", "missing"}, "publishing")
	assert.ErrorIs(t, err, message.ErrPublisherRequired)
	assert.NotErrorIs(t, err, message.ErrUnknownSubscription)

	err = r.SetSubscriptionsHandler([]string{"missing", "consumer"}, "publishing")
	assert.ErrorIs(t, err, message.ErrUnknownSubscription)
	assert.NotErrorIs(t, err, message.ErrPublisherRequired)
}

// Covers: "otherwise all in one step" and "UnregisterHandler removes any entry, returning ... ErrHandlerInUse while a
// subscription uses it." After a switch, the handler they left is free and the new one is in use.
func TestSubscriptionsHandler_moves_the_listed_subscriptions_to_the_new_handler(t *testing.T) {
	r := newRouter(t)
	publisher := &recordingPublisher{}
	require.NoError(t, r.RegisterHandler("a", produce("a")))
	require.NoError(t, r.RegisterHandler("b", produce("b")))
	addSubscription(t, r, "first", newFeed(), publisher, "a")
	addSubscription(t, r, "second", newFeed(), publisher, "a")
	run(t, r)

	require.NoError(t, r.SetSubscriptionsHandler([]string{"first", "second"}, "b"))
	assert.ErrorIs(t, r.UnregisterHandler("b"), message.ErrHandlerInUse)
	require.NoError(t, r.UnregisterHandler("a"))
	assert.ElementsMatch(t, []string{"b"}, catalogNames(r))
}

// Covers: "Duplicate IDs are fine; empty lists always return nil." and "UnregisterHandler removes any entry, returning
// ... ErrHandlerInUse while a subscription uses it." A repeated ID switches its subscription once.
func TestSubscriptionsHandler_accepts_repeated_ids_and_an_empty_list(t *testing.T) {
	r := newRouter(t)
	publisher := &recordingPublisher{}
	require.NoError(t, r.RegisterHandler("a", produce("a")))
	require.NoError(t, r.RegisterHandler("b", produce("b")))
	first, second := newFeed(), newFeed()
	addSubscription(t, r, "first", first, publisher, "a")
	addSubscription(t, r, "second", second, publisher, "a")
	run(t, r)

	require.NoError(t, r.SetSubscriptionsHandler([]string{}, "b"))
	require.NoError(t, r.SetSubscriptionsHandler(nil, "b"))
	require.NoError(t, r.SetSubscriptionsHandler(nil, "missing"), "an empty list returns nil whatever the name")
	first.process(t, "1")

	require.NoError(t, r.SetSubscriptionsHandler([]string{"first", "first"}, "b"))
	first.process(t, "2")
	second.process(t, "3")
	assert.Equal(t, []string{"out:a(1)", "out:b(2)", "out:a(3)"}, publisher.all())

	require.NoError(t, r.SetSubscriptionsHandler([]string{"first", "first"}, "a"))
	assert.NoError(t, r.UnregisterHandler("b"), "no subscription uses b any more")
	assert.ErrorIs(t, r.UnregisterHandler("a"), message.ErrHandlerInUse)
}
