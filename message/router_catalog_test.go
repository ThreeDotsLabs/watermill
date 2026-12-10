package message_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
)

// Covers: "Register methods add named functions without subscribing" and "consumer entries return nil messages and the
// consumer's error."
func TestHandlerCatalog_register_adds_handlers_without_a_subscription(t *testing.T) {
	r := newRouter(t)
	handlerErr := errors.New("consumer failed")

	require.NoError(t, r.RegisterHandler("producer", produce("producer")))
	require.NoError(t, r.RegisterConsumerHandler("consumer", func(*message.Message) error { return handlerErr }))

	handlers := r.Handlers()
	require.Contains(t, handlers, "producer")
	require.Contains(t, handlers, "consumer")

	msg := message.NewMessage(watermill.NewUUID(), message.Payload("1"))
	produced, err := handlers["producer"](msg)
	require.NoError(t, err)
	require.Len(t, produced, 1)
	assert.Equal(t, "producer(1)", string(produced[0].Payload))

	produced, err = handlers["consumer"](msg)
	assert.ErrorIs(t, err, handlerErr)
	assert.Nil(t, produced)

	for _, name := range []string{"producer", "consumer"} {
		assert.ErrorIs(t, r.SetSubscriptionHandler(name, name), message.ErrUnknownSubscription)
	}
}

// Covers: "returning DuplicateHandlerNameError{HandlerName: name} for a taken name" and "Failed calls, panics included,
// change nothing."
func TestHandlerCatalog_register_returns_an_error_for_a_taken_name(t *testing.T) {
	takenBy := map[string]func(r *message.Router, fn message.NoPublishHandlerFunc) error{
		"RegisterHandler": func(r *message.Router, fn message.NoPublishHandlerFunc) error {
			return r.RegisterHandler("taken", func(msg *message.Message) ([]*message.Message, error) { return nil, fn(msg) })
		},
		"RegisterConsumerHandler": func(r *message.Router, fn message.NoPublishHandlerFunc) error {
			return r.RegisterConsumerHandler("taken", fn)
		},
		"AddHandler": func(r *message.Router, fn message.NoPublishHandlerFunc) error {
			r.AddHandler("taken", "in", newFeed(), "out", &recordingPublisher{}, func(msg *message.Message) ([]*message.Message, error) {
				return nil, fn(msg)
			})
			return nil
		},
		"AddConsumerHandler": func(r *message.Router, fn message.NoPublishHandlerFunc) error {
			r.AddConsumerHandler("taken", "in", newFeed(), fn)
			return nil
		},
	}

	for method, take := range takenBy {
		t.Run(method, func(t *testing.T) {
			r := newRouter(t)
			calls := &log{}
			require.NoError(t, take(r, consume(calls, "first")))

			requireDuplicateName(t, r.RegisterHandler("taken", produce("second")), "taken")
			requireDuplicateName(t, r.RegisterConsumerHandler("taken", consume(calls, "third")), "taken")

			_, err := r.Handlers()["taken"](message.NewMessage("", message.Payload("1")))
			require.NoError(t, err)
			assert.Equal(t, []string{"first(1)"}, calls.all(), "the first handler stays in the catalog")
		})
	}
}

// Covers: "AddHandler and AddConsumerHandler use their name as catalog name and ID. A taken name makes them panic with
// DuplicateHandlerNameError, and a taken ID alone with an error wrapping ErrDuplicateSubscriptionID." and "Failed
// calls, panics included, change nothing."
func TestHandlerCatalog_add_handler_panics_for_a_taken_name_or_id(t *testing.T) {
	methods := map[string]func(r *message.Router, name string){
		"AddHandler": func(r *message.Router, name string) {
			r.AddHandler(name, "in", newFeed(), "out", &recordingPublisher{}, produce("new"))
		},
		"AddConsumerHandler": func(r *message.Router, name string) {
			r.AddConsumerHandler(name, "in", newFeed(), ignore)
		},
	}

	for method, add := range methods {
		t.Run(method, func(t *testing.T) {
			r := newRouter(t)
			require.NoError(t, r.RegisterConsumerHandler("only_name", ignore))
			require.NoError(t, r.RegisterConsumerHandler("name_and_id", ignore))
			addSubscription(t, r, "name_and_id", newFeed(), nil, "only_name")
			addSubscription(t, r, "only_id", newFeed(), nil, "only_name")

			requireDuplicateName(t, panicError(t, func() { add(r, "only_name") }), "only_name")
			requireDuplicateName(t, panicError(t, func() { add(r, "name_and_id") }), "name_and_id")
			require.ErrorIs(t, panicError(t, func() { add(r, "only_id") }), message.ErrDuplicateSubscriptionID)

			// Failures change nothing.
			assert.ElementsMatch(t, []string{"only_name", "name_and_id"}, catalogNames(r))
			assert.ErrorIs(t, r.SetSubscriptionHandler("only_name", "only_name"), message.ErrUnknownSubscription)

			add(r, "free")
			assert.Contains(t, r.Handlers(), "free")
			assert.NoError(t, r.SetSubscriptionHandler("free", "only_name"))
			requireDuplicateName(t, panicError(t, func() { add(r, "free") }), "free")
		})
	}
}

// Covers: "Handlers() is concurrency-safe, returning an independent snapshot"
func TestHandlerCatalog_handlers_returns_every_catalog_entry_and_no_subscription_id(t *testing.T) {
	r := newRouter(t)
	require.NoError(t, r.RegisterHandler("registered", produce("registered")))
	require.NoError(t, r.RegisterConsumerHandler("registered_consumer", ignore))
	r.AddHandler("added", "in", newFeed(), "out", &recordingPublisher{}, produce("added"))
	r.AddConsumerHandler("added_consumer", "in", newFeed(), ignore)
	addSubscription(t, r, "subscription", newFeed(), &recordingPublisher{}, "registered")

	// Switching changes what a subscription runs, not what the catalog holds.
	require.NoError(t, r.SetSubscriptionHandler("added", "registered"))

	assert.ElementsMatch(t, []string{"registered", "registered_consumer", "added", "added_consumer"}, catalogNames(r))
	produced, err := r.Handlers()["added"](message.NewMessage("", message.Payload("1")))
	require.NoError(t, err)
	require.Len(t, produced, 1)
	assert.Equal(t, "added(1)", string(produced[0].Payload))
}

// Covers: "AddSubscription and SetSubscriptionHandler check the ID first (a taken one gives ErrDuplicateSubscriptionID,
// a missing one ErrUnknownSubscription), then the name (ErrUnknownHandler), then the publisher" and "New errors match
// errors.Is."
func TestHandlerCatalog_errors_are_checked_in_order(t *testing.T) {
	r := newRouter(t)
	require.NoError(t, r.RegisterConsumerHandler("consumer", ignore))
	addSubscription(t, r, "subscription", newFeed(), nil, "consumer")
	r.AddHandler("added", "in", newFeed(), "out", &recordingPublisher{}, produce("added"))

	for _, id := range []string{"subscription", "added"} {
		for _, handlerName := range []string{"consumer", "missing", "added"} {
			_, err := r.AddSubscription(id, "in", newFeed(), "", nil, handlerName)
			assert.ErrorIs(t, err, message.ErrDuplicateSubscriptionID, "id %s, handler %s", id, handlerName)
		}
	}
	for _, handlerName := range []string{"consumer", "missing", "added"} {
		assert.ErrorIs(t, r.SetSubscriptionHandler("missing", handlerName), message.ErrUnknownSubscription, handlerName)
	}

	_, err := r.AddSubscription("new", "in", newFeed(), "", nil, "missing")
	assert.ErrorIs(t, err, message.ErrUnknownHandler)
	assert.ErrorIs(t, r.SetSubscriptionHandler("subscription", "missing"), message.ErrUnknownHandler)
	// A subscription ID is not a handler name.
	assert.ErrorIs(t, r.SetSubscriptionHandler("added", "subscription"), message.ErrUnknownHandler)

	sentinels := []error{
		message.ErrDuplicateSubscriptionID, message.ErrUnknownSubscription,
		message.ErrUnknownHandler, message.ErrPublisherRequired,
	}
	for i, a := range sentinels {
		for j, b := range sentinels {
			assert.Equal(t, i == j, errors.Is(a, b), "%v and %v", a, b)
		}
	}
}

// Covers: "a RegisterHandler or AddHandler function with a nil publisher gives ErrPublisherRequired" and "AddHandler
// accepts a nil Publisher."
func TestHandlerCatalog_publishing_handlers_require_a_publisher(t *testing.T) {
	r := newRouter(t)
	r.AddPublisherDecorators(message.MessageTransformPublisherDecorator(func(*message.Message) {}))
	calls := &log{}
	require.NoError(t, r.RegisterHandler("registered", produce("registered")))
	require.NoError(t, r.RegisterConsumerHandler("consumer", consume(calls, "consumer")))
	r.AddHandler("added", "in", newFeed(), "out", &recordingPublisher{}, produce("added"))

	feeds := map[string]*feed{"subscription": newFeed(), "added_consumer": newFeed()}
	addSubscription(t, r, "subscription", feeds["subscription"], nil, "consumer")
	r.AddConsumerHandler("added_consumer", "in", feeds["added_consumer"], consume(calls, "added_consumer"))

	requireRefused := func() {
		t.Helper()
		for _, handlerName := range []string{"registered", "added"} {
			_, err := r.AddSubscription("new", "in", newFeed(), "out", nil, handlerName)
			require.ErrorIs(t, err, message.ErrPublisherRequired, handlerName)
			for id := range feeds {
				require.ErrorIs(t, r.SetSubscriptionHandler(id, handlerName), message.ErrPublisherRequired, "%s to %s", id, handlerName)
			}
		}
	}

	requireRefused()
	run(t, r)
	requireRefused()

	// A nil publisher given to AddHandler is no publisher either.
	other := newRouter(t)
	require.NoError(t, other.RegisterHandler("registered", produce("registered")))
	other.AddHandler("added", "in", newFeed(), "", nil, produce("added"))
	require.ErrorIs(t, other.SetSubscriptionHandler("added", "registered"), message.ErrPublisherRequired)
	// Once switched away, a nil-publisher subscription can't switch back to its own AddHandler function either.
	require.NoError(t, other.RegisterConsumerHandler("consumer", consume(calls, "other consumer")))
	require.NoError(t, other.SetSubscriptionHandler("added", "consumer"))
	require.ErrorIs(t, other.SetSubscriptionHandler("added", "added"), message.ErrPublisherRequired)
	require.ErrorIs(t, other.SetSubscriptionsHandler([]string{"added"}, "added"), message.ErrPublisherRequired)

	// Failures change nothing.
	feeds["subscription"].process(t, "1")
	feeds["added_consumer"].process(t, "2")
	assert.Equal(t, []string{"consumer(1)", "added_consumer(2)"}, calls.all())
}

// Covers: "a RegisterHandler or AddHandler function with a nil publisher gives ErrPublisherRequired" and "Handler and
// middleware output is published with a publisher, consumer handlers included". A consumer handler needs no publisher,
// and works with one.
func TestHandlerCatalog_consumer_handlers_run_with_and_without_a_publisher(t *testing.T) {
	r := newRouter(t)
	r.AddPublisherDecorators(message.MessageTransformPublisherDecorator(func(*message.Message) {}))
	calls := &log{}
	publisher := &recordingPublisher{}
	require.NoError(t, r.RegisterConsumerHandler("registered", consume(calls, "registered")))
	r.AddConsumerHandler("added", "in", newFeed(), consume(calls, "added"))

	with, without := newFeed(), newFeed()
	addSubscription(t, r, "with", with, publisher, "registered")
	addSubscription(t, r, "without", without, nil, "registered")
	run(t, r)

	with.process(t, "1")
	without.process(t, "2")
	require.NoError(t, r.SetSubscriptionHandler("with", "added"))
	require.NoError(t, r.SetSubscriptionHandler("without", "added"))
	with.process(t, "3")
	without.process(t, "4")

	assert.Equal(t, []string{"registered(1)", "registered(2)", "added(3)", "added(4)"}, calls.all())
	assert.Empty(t, publisher.all())
}

// Covers: "Failed calls, panics included, change nothing."
func TestHandlerCatalog_failed_calls_change_nothing(t *testing.T) {
	r := newRouter(t)
	publisher := &recordingPublisher{}
	in, refused := newFeed(), newFeed()
	require.NoError(t, r.RegisterHandler("a", produce("a")))
	addSubscription(t, r, "subscription", in, publisher, "a")
	stopped := run(t, r)

	_, err := r.AddSubscription("subscription", "other_in", refused, "other_out", nil, "a")
	require.ErrorIs(t, err, message.ErrDuplicateSubscriptionID)
	_, err = r.AddSubscription("refused", "in", refused, "out", publisher, "missing")
	require.ErrorIs(t, err, message.ErrUnknownHandler)
	_, err = r.AddSubscription("refused", "in", refused, "out", nil, "a")
	require.ErrorIs(t, err, message.ErrPublisherRequired)
	require.ErrorIs(t, r.SetSubscriptionHandler("subscription", "missing"), message.ErrUnknownHandler)
	require.NoError(t, r.RunHandlers(t.Context()))

	in.process(t, "1")
	assert.Equal(t, []string{"out:a(1)"}, publisher.all())
	assert.Zero(t, refused.timesSubscribed())
	assert.ErrorIs(t, r.SetSubscriptionHandler("refused", "a"), message.ErrUnknownSubscription)
	assert.Equal(t, []string{"a"}, catalogNames(r))

	// The refused subscriptions don't keep the router open.
	require.NoError(t, r.Close())
	wait(t, stopped, "Run to return")
}

// Covers: "Handlers() is concurrency-safe". Go stops the program when a map is read and written at once.
func TestHandlerCatalog_handlers_is_safe_while_the_catalog_changes(t *testing.T) {
	r := newRouter(t)
	const registrations = 5000

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < registrations; i++ {
			assert.NoError(t, r.RegisterConsumerHandler(fmt.Sprint(i), ignore))
		}
	}()

	for running := true; running; {
		select {
		case <-done:
			running = false
		default:
			r.Handlers()
		}
	}
	assert.Len(t, r.Handlers(), registrations)
}

// Covers: "Handlers() ... returning an independent snapshot". Changing the returned map leaves the catalog as it is,
// and later catalog changes don't reach a map returned earlier.
func TestHandlerCatalog_handlers_returns_an_independent_snapshot(t *testing.T) {
	r := newRouter(t)
	require.NoError(t, r.RegisterHandler("registered", produce("registered")))

	snapshot := r.Handlers()
	delete(snapshot, "registered")
	snapshot["injected"] = produce("injected")
	assert.ElementsMatch(t, []string{"registered"}, catalogNames(r))

	earlier := r.Handlers()
	require.NoError(t, r.RegisterConsumerHandler("later", ignore))
	assert.NotContains(t, earlier, "later")
	assert.ElementsMatch(t, []string{"registered"}, keys(earlier))
}

func keys(handlers map[string]message.HandlerFunc) []string {
	names := []string{}
	for name := range handlers {
		names = append(names, name)
	}
	return names
}
