package message_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ThreeDotsLabs/watermill/message"
)

// Covers: "Once Stopped() closes, the subscription's ID is reusable, its handler no longer in use, and any catalog
// entry it created gone." Registered handlers were not created with a subscription, so they stay.
func TestSubscriptionStop_frees_the_id_and_keeps_registered_handlers(t *testing.T) {
	r := newRouter(t)
	publisher := &recordingPublisher{}
	require.NoError(t, r.RegisterHandler("a", produce("a")))
	require.NoError(t, r.RegisterConsumerHandler("consumer", ignore))
	keepOpen(r)
	run(t, r)

	expected := []string{}
	for i := 0; i < 100; i++ {
		in := newFeed()
		h := addSubscription(t, r, "subscription", in, publisher, "a")
		require.NoError(t, r.RunHandlers(context.Background()))
		in.process(t, fmt.Sprint(i))
		expected = append(expected, fmt.Sprintf("out:a(%d)", i))
		require.NoError(t, r.SetSubscriptionHandler("subscription", "consumer"))
		stop(t, h)

		require.ErrorIs(t, r.SetSubscriptionHandler("subscription", "a"), message.ErrUnknownSubscription)
		require.ElementsMatch(t, []string{"a", "consumer", "keep_open"}, catalogNames(r))
	}
	assert.Equal(t, expected, publisher.all())
}

// Covers: "Once Stopped() closes, the subscription's ID is reusable, its handler no longer in use, and any catalog
// entry it created gone."
func TestSubscriptionStop_removes_the_entry_created_by_add_handler(t *testing.T) {
	methods := map[string]func(r *message.Router, in *feed, calls *log, label string) *message.Handler{
		"AddHandler": func(r *message.Router, in *feed, calls *log, label string) *message.Handler {
			return r.AddHandler("added", "in", in, "out", &recordingPublisher{}, func(msg *message.Message) ([]*message.Message, error) {
				return nil, consume(calls, label)(msg)
			})
		},
		"AddConsumerHandler": func(r *message.Router, in *feed, calls *log, label string) *message.Handler {
			return r.AddConsumerHandler("added", "in", in, consume(calls, label))
		},
	}

	for method, add := range methods {
		t.Run(method, func(t *testing.T) {
			r := newRouter(t)
			calls := &log{}
			require.NoError(t, r.RegisterConsumerHandler("registered", ignore))
			keepOpen(r)
			run(t, r)

			expected := []string{}
			for i := 0; i < 100; i++ {
				in := newFeed()
				h := add(r, in, calls, fmt.Sprint(i))
				require.NoError(t, r.RunHandlers(context.Background()))
				in.process(t, "x")
				expected = append(expected, fmt.Sprintf("%d(x)", i))
				if i%2 == 1 {
					// The entry of the call goes, not the one the subscription runs when it stops.
					require.NoError(t, r.SetSubscriptionHandler("added", "registered"))
				}
				stop(t, h)

				require.ElementsMatch(t, []string{"registered", "keep_open"}, catalogNames(r))
				require.ErrorIs(t, r.SetSubscriptionHandler("keep_open", "added"), message.ErrUnknownHandler)
				require.ErrorIs(t, r.SetSubscriptionHandler("added", "registered"), message.ErrUnknownSubscription)
			}
			assert.Equal(t, expected, calls.all())

			// The name is free for an explicit registration too.
			require.NoError(t, r.RegisterConsumerHandler("added", ignore))
		})
	}
}

// Covers: "Once Stopped() closes, the subscription's ID is reusable, its handler no longer in use, and any catalog
// entry it created gone" and "Any string is a valid name or ID."
func TestSubscriptionStop_removes_the_entry_of_an_empty_name(t *testing.T) {
	methods := map[string]func(r *message.Router, in *feed) *message.Handler{
		"AddHandler": func(r *message.Router, in *feed) *message.Handler {
			return r.AddHandler("", "in", in, "out", &recordingPublisher{}, produce("empty"))
		},
		"AddConsumerHandler": func(r *message.Router, in *feed) *message.Handler {
			return r.AddConsumerHandler("", "in", in, ignore)
		},
	}

	for method, add := range methods {
		t.Run(method, func(t *testing.T) {
			r := newRouter(t)
			keepOpen(r)
			run(t, r)

			for i := 0; i < 3; i++ {
				in := newFeed()
				h := add(r, in)
				require.Contains(t, catalogNames(r), "")
				require.NoError(t, r.RunHandlers(context.Background()))
				in.process(t, fmt.Sprint(i))
				stop(t, h)

				require.ElementsMatch(t, []string{"keep_open"}, catalogNames(r))
				require.ErrorIs(t, r.SetSubscriptionHandler("", "keep_open"), message.ErrUnknownSubscription)
			}

			// The name is free for an explicit registration too.
			require.NoError(t, r.RegisterConsumerHandler("", ignore))
		})
	}
}

// Covers: "any catalog entry it created gone, freeing the name; subscriptions on that entry keep its function and name
// until switched." and "catalog changes never replace a bound function."
func TestSubscriptionStop_other_subscriptions_keep_running_a_removed_handler(t *testing.T) {
	r := newRouter(t)
	calls := &log{}
	owner, other := newFeed(), newFeed()
	ownerHandler := r.AddConsumerHandler("shared", "in", owner, func(msg *message.Message) error {
		return consume(calls, "old "+message.HandlerNameFromCtx(msg.Context()))(msg)
	})
	addSubscription(t, r, "other", other, nil, "shared")
	run(t, r)

	other.process(t, "1")
	stop(t, ownerHandler)
	require.Empty(t, catalogNames(r))
	_, err := r.AddSubscription("new", "in", newFeed(), "", nil, "shared")
	require.ErrorIs(t, err, message.ErrUnknownHandler)
	require.ErrorIs(t, r.SetSubscriptionHandler("other", "shared"), message.ErrUnknownHandler)
	other.process(t, "2")

	// A new handler with the same name is another handler.
	require.NoError(t, r.RegisterConsumerHandler("shared", consume(calls, "new")))
	other.process(t, "3")
	require.NoError(t, r.SetSubscriptionHandler("other", "shared"))
	other.process(t, "4")

	assert.Equal(t, []string{"old shared(1)", "old shared(2)", "old shared(3)", "new(4)"}, calls.all())
	assert.Equal(t, 1, other.timesSubscribed())
}

// Covers: "The router closes once every added subscription stops." Registered handlers are not subscriptions, so they
// don't keep it open, and they stay in the catalog.
func TestSubscriptionStop_router_closes_after_the_last_subscription(t *testing.T) {
	r := newRouter(t)
	require.NoError(t, r.RegisterHandler("producer", produce("producer")))
	require.NoError(t, r.RegisterConsumerHandler("consumer", ignore))
	first := addSubscription(t, r, "first", newFeed(), nil, "consumer")
	lastFeed := newFeed()
	last := r.AddConsumerHandler("last", "in", lastFeed, ignore)
	stopped := run(t, r)

	stop(t, first)
	lastFeed.process(t, "1")
	assert.False(t, r.IsClosed(), "one subscription is still running")

	stop(t, last)
	wait(t, stopped, "the router to close")
	assert.True(t, r.IsClosed())
	assert.ElementsMatch(t, []string{"producer", "consumer"}, catalogNames(r))
}

// requireReturnsWhileClosing closes the router while a handler is running, and makes the handler run call. It fails when
// call returns only because Close gave up on the handler. Then it runs outside, if any, with the same requirement.
func requireReturnsWhileClosing(t *testing.T, what string, call func(r *message.Router), outside func(r *message.Router)) {
	t.Helper()

	r := newRouter(t)
	in := newFeed()
	started, returned, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })

	require.NoError(t, r.RegisterConsumerHandler("other", ignore))
	require.NoError(t, r.RegisterConsumerHandler("registered", func(*message.Message) error {
		close(started)
		// The router closes its subscribers once Close is under way, and Close then waits for this message.
		<-in.closed
		call(r)
		close(returned)
		<-release
		return nil
	}))
	addSubscription(t, r, "subscription", in, nil, "registered")
	run(t, r)
	t.Cleanup(releaseOnce) // runs before the cleanup of run, so a failed test does not hang

	msg := in.send(t, "1")
	wait(t, started, "the handler to start")

	closeErr, closeReturned := make(chan error, 1), make(chan struct{})
	go func() {
		closeErr <- r.Close()
		close(closeReturned)
	}()

	// While the handler runs, Close can return only by giving up after CloseTimeout.
	requireBeforeClose := func(done <-chan struct{}, where string) {
		t.Helper()
		select {
		case <-done:
		case <-closeReturned:
			require.FailNow(t, what+" called "+where+" the handler waited until Close timed out")
		}
	}

	requireBeforeClose(returned, "from")
	if outside != nil {
		outsideReturned := make(chan struct{})
		go func() {
			outside(r)
			close(outsideReturned)
		}()
		requireBeforeClose(outsideReturned, "outside")
	}

	releaseOnce()
	waitAcked(t, msg)
	wait(t, closeReturned, "Close to return")
	require.NoError(t, <-closeErr)
}

// Covers: "Switching never waits for startup, processing or shutdown."
func TestSubscriptionStop_switch_does_not_wait_while_the_router_closes(t *testing.T) {
	t.Run("SetSubscriptionHandler", func(t *testing.T) {
		set := func(r *message.Router) {
			if err := r.SetSubscriptionHandler("subscription", "other"); err != nil {
				assert.ErrorIs(t, err, message.ErrUnknownSubscription)
			}
		}
		requireReturnsWhileClosing(t, "SetSubscriptionHandler", set, set)
	})
	t.Run("SetSubscriptionsHandler", func(t *testing.T) {
		set := func(r *message.Router) {
			if err := r.SetSubscriptionsHandler([]string{"subscription"}, "other"); err != nil {
				assert.ErrorIs(t, err, message.ErrUnknownSubscription)
			}
		}
		requireReturnsWhileClosing(t, "SetSubscriptionsHandler", set, set)
	})
}

// Covers: "A subscription's own middleware applies only to it". A later subscription with the same ID is another
// subscription. Router middleware still applies.
func TestSubscriptionStop_reused_id_does_not_inherit_middleware(t *testing.T) {
	r := newRouter(t)
	calls := &log{}
	noting := func(label string) message.HandlerMiddleware {
		return func(h message.HandlerFunc) message.HandlerFunc {
			return func(msg *message.Message) ([]*message.Message, error) {
				calls.add(label + "(" + string(msg.Payload) + ")")
				return h(msg)
			}
		}
	}
	r.AddMiddleware(noting("router"))
	require.NoError(t, r.RegisterConsumerHandler("consumer", ignore))
	keepOpen(r)
	run(t, r)

	start := func(payload string, add func(in *feed) *message.Handler, middleware ...message.HandlerMiddleware) {
		t.Helper()
		in := newFeed()
		h := add(in)
		h.AddMiddleware(middleware...)
		require.NoError(t, r.RunHandlers(context.Background()))
		in.process(t, payload)
		stop(t, h)
	}
	subscription := func(in *feed) *message.Handler { return addSubscription(t, r, "reused", in, nil, "consumer") }
	added := func(in *feed) *message.Handler { return r.AddConsumerHandler("reused", "in", in, ignore) }

	start("1", subscription, noting("first"))
	start("2", subscription, noting("second"))
	start("3", added, noting("third"))
	start("4", subscription)

	assert.Equal(t, []string{
		"router(1)", "first(1)",
		"router(2)", "second(2)",
		"router(3)", "third(3)",
		"router(4)",
	}, calls.all())
}
