package message_test

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
)

// waitLimit only bounds a hung test. No test passes or fails on how long something takes.
const waitLimit = 30 * time.Second

func wait(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()

	select {
	case <-ch:
	case <-time.After(waitLimit):
		require.FailNow(t, "timed out waiting for "+what)
	}
}

// feed is a Subscriber that delivers exactly the messages a test sends. Each test subscription has its own feed.
type feed struct {
	messages  chan *message.Message
	closed    chan struct{}
	closeOnce sync.Once

	lock          sync.Mutex
	subscriptions int
}

func newFeed() *feed {
	return &feed{messages: make(chan *message.Message), closed: make(chan struct{})}
}

func (f *feed) Subscribe(ctx context.Context, _ string) (<-chan *message.Message, error) {
	f.lock.Lock()
	f.subscriptions++
	f.lock.Unlock()

	out := make(chan *message.Message)
	go func() {
		defer close(out)
		for {
			select {
			case msg := <-f.messages:
				select {
				case out <- msg:
				case <-ctx.Done():
					return
				case <-f.closed:
					return
				}
			case <-ctx.Done():
				return
			case <-f.closed:
				return
			}
		}
	}()

	return out, nil
}

func (f *feed) Close() error {
	f.closeOnce.Do(func() { close(f.closed) })
	return nil
}

func (f *feed) timesSubscribed() int {
	f.lock.Lock()
	defer f.lock.Unlock()
	return f.subscriptions
}

func (f *feed) isClosed() bool {
	select {
	case <-f.closed:
		return true
	default:
		return false
	}
}

// send delivers a new message and returns it without waiting for it to be processed.
func (f *feed) send(t *testing.T, payload string) *message.Message {
	t.Helper()

	msg := message.NewMessage(watermill.NewUUID(), message.Payload(payload))
	select {
	case f.messages <- msg:
	case <-time.After(waitLimit):
		require.FailNow(t, "the subscription did not take the message "+payload)
	}
	return msg
}

// process delivers a new message and waits until the router acks it.
func (f *feed) process(t *testing.T, payload string) {
	t.Helper()
	waitAcked(t, f.send(t, payload))
}

func waitAcked(t *testing.T, msg *message.Message) {
	t.Helper()

	select {
	case <-msg.Acked():
	case <-msg.Nacked():
		require.FailNow(t, "message nacked: "+string(msg.Payload))
	case <-time.After(waitLimit):
		require.FailNow(t, "message not processed: "+string(msg.Payload))
	}
}

// log collects strings from several goroutines.
type log struct {
	lock    sync.Mutex
	entries []string
}

func (l *log) add(entry string) {
	l.lock.Lock()
	defer l.lock.Unlock()
	l.entries = append(l.entries, entry)
}

func (l *log) all() []string {
	l.lock.Lock()
	defer l.lock.Unlock()
	return append([]string{}, l.entries...)
}

// recordingPublisher records each published message as "topic:payload".
type recordingPublisher struct {
	log
}

func (p *recordingPublisher) Publish(topic string, messages ...*message.Message) error {
	for _, msg := range messages {
		p.add(topic + ":" + string(msg.Payload))
	}
	return nil
}

func (p *recordingPublisher) Close() error { return nil }

// produce returns a handler that publishes "<label>(<payload>)".
func produce(label string) message.HandlerFunc {
	return func(msg *message.Message) ([]*message.Message, error) {
		out := message.NewMessage(watermill.NewUUID(), message.Payload(label+"("+string(msg.Payload)+")"))
		return []*message.Message{out}, nil
	}
}

// consume returns a consumer handler that records "<label>(<payload>)".
func consume(calls *log, label string) message.NoPublishHandlerFunc {
	return func(msg *message.Message) error {
		calls.add(label + "(" + string(msg.Payload) + ")")
		return nil
	}
}

func ignore(*message.Message) error { return nil }

func newRouter(t *testing.T) *message.Router {
	t.Helper()

	r, err := message.NewRouter(message.RouterConfig{CloseTimeout: waitLimit}, watermill.NopLogger{})
	require.NoError(t, err)
	return r
}

// run starts the router and closes it when the test ends. The returned channel is closed when Run returns.
func run(t *testing.T, r *message.Router) <-chan struct{} {
	t.Helper()

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		assert.NoError(t, r.Run(context.Background()))
	}()
	t.Cleanup(func() {
		assert.NoError(t, r.Close())
		wait(t, stopped, "Run to return")
	})
	wait(t, r.Running(), "the router to run")
	return stopped
}

// keepOpen adds a subscription that never stops, so the router stays open when the others stop.
func keepOpen(r *message.Router) {
	r.AddConsumerHandler("keep_open", "keep_open", newFeed(), ignore)
}

// stop stops the subscription and returns as soon as Stopped() closes. It polls the channel, because a goroutine that
// sleeps on it wakes up late enough for work the router should have done before closing it.
func stop(t *testing.T, h *message.Handler) {
	t.Helper()
	h.Stop()

	deadline := time.Now().Add(waitLimit)
	for time.Now().Before(deadline) {
		for i := 0; i < 1000; i++ {
			select {
			case <-h.Stopped():
				return
			default:
			}
		}
		runtime.Gosched()
	}
	require.FailNow(t, "timed out waiting for the subscription to stop")
}

func addSubscription(t *testing.T, r *message.Router, id string, sub message.Subscriber, pub message.Publisher, handlerName string) *message.Handler {
	t.Helper()

	h, err := r.AddSubscription(id, "in", sub, "out", pub, handlerName)
	require.NoError(t, err)
	require.NotNil(t, h)
	return h
}

func catalogNames(r *message.Router) []string {
	names := []string{}
	for name := range r.Handlers() {
		names = append(names, name)
	}
	return names
}

func requireDuplicateName(t *testing.T, err error, name string) {
	t.Helper()

	var duplicate message.DuplicateHandlerNameError
	require.True(t, errors.As(err, &duplicate), "expected DuplicateHandlerNameError, got %v", err)
	require.Equal(t, name, duplicate.HandlerName)
}

// panicError runs fn and returns the error it panics with.
func panicError(t *testing.T, fn func()) (err error) {
	t.Helper()

	defer func() {
		recovered := recover()
		require.NotNil(t, recovered, "expected a panic")
		var ok bool
		err, ok = recovered.(error)
		require.True(t, ok, "expected a panic with an error, got %v", recovered)
	}()
	fn()
	return nil
}
