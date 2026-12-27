package middleware_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/ThreeDotsLabs/watermill/message/router/middleware"
	"github.com/ThreeDotsLabs/watermill/pubsub/gochannel"
)

func TestDeduplicatorMiddleware(t *testing.T) {
	t.Parallel()

	count := 0
	d := &middleware.Deduplicator{
		KeyFactory: middleware.NewMessageHasherAdler32(1024),
		// KeyFactory: middleware.NewMessageHasherSHA256(1024),
		Timeout: time.Second,
	}
	h := d.Middleware(func(msg *message.Message) (messages []*message.Message, e error) {
		count++
		return nil, nil
	})

	for i := 0; i < 6; i++ { // only one should go through
		msg := message.NewMessage(
			fmt.Sprintf("first%d", i),
			[]byte("1"),
		)
		_, err := h(msg)
		assert.NoError(t, err)
	}

	for i := 0; i < 2; i++ { // only one should go through
		msg := message.NewMessage(
			fmt.Sprintf("second%d", i),
			[]byte("2"),
		)
		_, err := h(msg)
		assert.NoError(t, err)
	}

	assert.Equal(t, 2, count)
}

func TestDeduplicatorPublisherDecorator(t *testing.T) {
	t.Parallel()

	pubSub := gochannel.NewGoChannel(gochannel.Config{
		OutputChannelBuffer: 100,
		Persistent:          true,
	}, nil)
	defer func() { _ = pubSub.Close() }()

	const testDedupeTopic = "testTopic"
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond*50)
	defer cancel()

	d := &middleware.Deduplicator{
		KeyFactory: middleware.NewMessageHasherAdler32(1024),
		// KeyFactory: middleware.NewMessageHasherSHA256(1024),
		Timeout: time.Second,
	}
	decorated, err := d.PublisherDecorator()(pubSub)
	assert.NoError(t, err)

	for i := 0; i < 6; i++ { // only one should go through
		msg := message.NewMessage(
			fmt.Sprintf("first%d", i),
			[]byte("1"),
		)
		err := decorated.Publish(testDedupeTopic, msg)
		assert.NoError(t, err)
	}

	for i := 0; i < 2; i++ { // only one should go through
		msg := message.NewMessage(
			fmt.Sprintf("second%d", i),
			[]byte("2"),
		)
		err := decorated.Publish(testDedupeTopic, msg)
		assert.NoError(t, err)
	}

	got, err := pubSub.Subscribe(ctx, testDedupeTopic)
	assert.NoError(t, err)
	count := 0
	for m := range got {
		count++
		m.Ack()
		t.Log("got message:", m.UUID)
	}
	assert.Equal(t, 2, count)
}

func TestMessageHasherAdler32(t *testing.T) {
	t.Parallel()

	short := middleware.NewMessageHasherAdler32(0)
	full := middleware.NewMessageHasherAdler32(middleware.MessageHasherReadLimitMinimum)

	msg := message.NewMessage("adlerTest", []byte("some random data"))
	h1, err := short(msg)
	assert.NoError(t, err)
	h2, err := full(msg)
	assert.NoError(t, err)

	if h1 != h2 {
		t.Fatal("MessageHasherReadLimitMinimum did not apply to Adler32 message hasher")
	}
}

func TestMessageHasherSHA256(t *testing.T) {
	t.Parallel()

	short := middleware.NewMessageHasherSHA256(0)
	full := middleware.NewMessageHasherSHA256(middleware.MessageHasherReadLimitMinimum)

	msg := message.NewMessage("adlerTest", []byte("some random data"))
	h1, err := short(msg)
	assert.NoError(t, err)
	h2, err := full(msg)
	assert.NoError(t, err)

	if h1 != h2 {
		t.Fatal("MessageHasherReadLimitMinimum did not apply to SHA256 message hasher")
	}
}

func TestMessageHasherFromMetadataField(t *testing.T) {
	t.Parallel()

	field := "hash"
	value := "someHash"
	msg := message.NewMessage("one", []byte("1"))
	msg.Metadata[field] = value
	metadataPull := middleware.NewMessageHasherFromMetadataField(field)

	h, err := metadataPull(msg)
	assert.NoError(t, err)
	assert.Equal(t, h, value)

	delete(msg.Metadata, field) // empty out
	_, err = metadataPull(msg)
	assert.Error(t, err)
}

func TestMapExpiringKeyRepositoryCleanup(t *testing.T) {
	t.Parallel()
	wait := time.Millisecond * 5
	kr, err := middleware.NewMapExpiringKeyRepository(wait)
	if err != nil {
		t.Fatal(err)
	}

	count := 0
	d := &middleware.Deduplicator{
		Repository: kr,
		KeyFactory: middleware.NewMessageHasherAdler32(1024),
		Timeout:    time.Second,
	}
	h := d.Middleware(func(msg *message.Message) (messages []*message.Message, e error) {
		count++
		return nil, nil
	})

	for i := 0; i < 6; i++ { // only one should go through
		msg := message.NewMessage(
			fmt.Sprintf("expiring%d", i),
			fmt.Appendf(nil, "expiring%d", i),
		)
		_, err := h(msg)
		assert.NoError(t, err)
	}

	type supportsLen interface {
		Len() int
	}
	measurable, ok := kr.(supportsLen)
	if !ok {
		t.Fatal("repository does not allow measuring its length")
	}

	if l := measurable.Len(); l != 6 {
		t.Errorf("expected 6 tags, but %d remain", l)
	}

	assert.Eventually(
		t,
		func() bool {
			return count == 6
		},
		wait*3,
		time.Millisecond,
		"sent six messages, but only received %d", count,
	)
	assert.Eventually(
		t,
		func() bool {
			return measurable.Len() == 0
		},
		wait*3,
		time.Millisecond,
		"tags should have been cleaned out, but %d remain",
		measurable.Len(),
	)
}

func TestDeduplicatorMiddleware_HandlerErrorAllowsRedelivery(t *testing.T) {
	t.Parallel()

	d := &middleware.Deduplicator{Timeout: time.Second}
	attempts := 0
	h := d.Middleware(func(msg *message.Message) ([]*message.Message, error) {
		attempts++
		if attempts == 1 {
			return nil, errors.New("temporary failure")
		}
		return nil, nil
	})

	_, err := h(message.NewMessage("first", []byte("order-1")))
	require.Error(t, err)

	_, err = h(message.NewMessage("redelivery", []byte("order-1")))
	require.NoError(t, err)
	assert.Equal(t, 2, attempts, "redelivered message should reach the handler after a failure")

	_, err = h(message.NewMessage("duplicate-after-success", []byte("order-1")))
	require.NoError(t, err)
	assert.Equal(t, 2, attempts, "message processed successfully should still be deduplicated")
}

func TestDeduplicatorMiddleware_HandlerPanicAllowsRedelivery(t *testing.T) {
	t.Parallel()

	d := &middleware.Deduplicator{Timeout: time.Second}
	attempts := 0
	h := d.Middleware(func(msg *message.Message) ([]*message.Message, error) {
		attempts++
		if attempts == 1 {
			panic("temporary panic")
		}
		return nil, nil
	})

	func() {
		defer func() {
			recovered := recover()
			require.Equal(t, "temporary panic", recovered)
		}()
		_, _ = h(message.NewMessage("first", []byte("order-panic")))
		t.Fatal("handler panic should propagate")
	}()

	_, err := h(message.NewMessage("redelivery", []byte("order-panic")))
	require.NoError(t, err)
	assert.Equal(t, 2, attempts, "redelivered message should reach the handler after a panic")

	_, err = h(message.NewMessage("duplicate-after-success", []byte("order-panic")))
	require.NoError(t, err)
	assert.Equal(t, 2, attempts, "message processed successfully after a panic should still be deduplicated")
}

func TestDeduplicatorMiddleware_RecovererOutsideDeduplicatorAllowsRedelivery(t *testing.T) {
	t.Parallel()

	d := &middleware.Deduplicator{Timeout: time.Second}
	attempts := 0
	h := middleware.Recoverer(d.Middleware(func(msg *message.Message) ([]*message.Message, error) {
		attempts++
		if attempts == 1 {
			panic("temporary panic")
		}
		return nil, nil
	}))

	_, err := h(message.NewMessage("first", []byte("order-recoverer")))
	require.Error(t, err)

	_, err = h(message.NewMessage("redelivery", []byte("order-recoverer")))
	require.NoError(t, err)
	assert.Equal(t, 2, attempts, "Recoverer outside Deduplicator should still allow redelivery after a panic")
}

func TestDeduplicatorMiddleware_SuccessStillDeduplicatesRedelivery(t *testing.T) {
	t.Parallel()

	d := &middleware.Deduplicator{Timeout: time.Second}
	attempts := 0
	h := d.Middleware(func(msg *message.Message) ([]*message.Message, error) {
		attempts++
		return nil, nil
	})

	_, err := h(message.NewMessage("first", []byte("order-1")))
	require.NoError(t, err)

	_, err = h(message.NewMessage("redelivery", []byte("order-1")))
	require.NoError(t, err)
	assert.Equal(t, 1, attempts, "redelivered message after successful handling should be dropped")
}

func TestDeduplicatorMiddleware_RetryOutsideDeduplicator(t *testing.T) {
	t.Parallel()

	d := &middleware.Deduplicator{Timeout: time.Second}
	retry := middleware.Retry{MaxRetries: 2}

	attempts := 0
	h := retry.Middleware(d.Middleware(func(msg *message.Message) ([]*message.Message, error) {
		attempts++
		if attempts == 1 {
			return nil, errors.New("temporary failure")
		}
		return nil, nil
	}))

	_, err := h(message.NewMessage("retry", []byte("order-1")))
	require.NoError(t, err)
	assert.Equal(t, 2, attempts, "retry outside the deduplicator should reach the handler again")
}

func TestDeduplicatorMiddleware_ConcurrentDuplicatesProcessedOnce(t *testing.T) {
	t.Parallel()

	d := &middleware.Deduplicator{Timeout: time.Second}

	var processed atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	var startOnce sync.Once

	h := d.Middleware(func(msg *message.Message) ([]*message.Message, error) {
		processed.Add(1)
		startOnce.Do(func() { close(started) })
		<-release
		return nil, nil
	})

	const goroutines = 32
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func(i int) {
			defer wg.Done()
			_, err := h(message.NewMessage(fmt.Sprintf("concurrent-%d", i), []byte("same-payload")))
			assert.NoError(t, err)
		}(i)
	}

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("handler was not invoked")
	}
	close(release)
	wg.Wait()

	assert.Equal(t, int32(1), processed.Load(), "concurrent duplicate deliveries should be processed once")
}

func TestDeduplicatorMiddleware_ConcurrentFailureThenRedelivery(t *testing.T) {
	t.Parallel()

	d := &middleware.Deduplicator{Timeout: time.Second}

	var attempts atomic.Int32
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var startOnce sync.Once

	h := d.Middleware(func(msg *message.Message) ([]*message.Message, error) {
		n := attempts.Add(1)
		if n == 1 {
			startOnce.Do(func() { close(firstStarted) })
			<-releaseFirst
			return nil, errors.New("temporary failure")
		}
		return nil, nil
	})

	errCh := make(chan error, 1)
	go func() {
		_, err := h(message.NewMessage("in-flight", []byte("same-payload")))
		errCh <- err
	}()

	select {
	case <-firstStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("first handler invocation did not start")
	}

	const duplicates = 16
	var wg sync.WaitGroup
	wg.Add(duplicates)
	for i := 0; i < duplicates; i++ {
		go func(i int) {
			defer wg.Done()
			_, err := h(message.NewMessage(fmt.Sprintf("dup-%d", i), []byte("same-payload")))
			assert.NoError(t, err)
		}(i)
	}
	wg.Wait()
	assert.Equal(t, int32(1), attempts.Load(), "in-flight duplicates should be dropped")

	close(releaseFirst)
	require.Error(t, <-errCh)

	_, err := h(message.NewMessage("after-failure", []byte("same-payload")))
	require.NoError(t, err)
	assert.Equal(t, int32(2), attempts.Load(), "redelivery after a failed in-flight handler should be processed")
}

func TestDeduplicatorMiddleware_CustomRepositoryForget(t *testing.T) {
	t.Parallel()

	repo := newMemoryForgetRepository()
	d := &middleware.Deduplicator{
		Repository: repo,
		Timeout:    time.Second,
	}

	attempts := 0
	h := d.Middleware(func(msg *message.Message) ([]*message.Message, error) {
		attempts++
		if attempts == 1 {
			return nil, errors.New("temporary failure")
		}
		return nil, nil
	})

	_, err := h(message.NewMessage("first", []byte("custom-repo")))
	require.Error(t, err)

	_, err = h(message.NewMessage("redelivery", []byte("custom-repo")))
	require.NoError(t, err)
	assert.Equal(t, 2, attempts)
	assert.Equal(t, 1, repo.forgetCalls)
}

func TestDeduplicatorMiddleware_RouterRedeliversAfterHandlerError(t *testing.T) {
	t.Parallel()

	logger := watermill.NopLogger{}
	pubSub := gochannel.NewGoChannel(gochannel.Config{BlockPublishUntilSubscriberAck: true}, logger)
	defer func() { _ = pubSub.Close() }()

	router, err := message.NewRouter(message.RouterConfig{}, logger)
	require.NoError(t, err)
	router.AddMiddleware((&middleware.Deduplicator{Timeout: time.Second}).Middleware)

	var attempts atomic.Int32
	processed := make(chan struct{})
	router.AddConsumerHandler("handler", "orders", pubSub, func(msg *message.Message) error {
		n := attempts.Add(1)
		if n == 1 {
			return errors.New("temporary failure")
		}
		close(processed)
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = router.Run(ctx)
	}()
	<-router.Running()

	require.NoError(t, pubSub.Publish("orders", message.NewMessage(watermill.NewUUID(), []byte("order-1"))))

	select {
	case <-processed:
	case <-time.After(2 * time.Second):
		t.Fatalf("message was acked but never processed (attempts: %d)", attempts.Load())
	}

	assert.Equal(t, int32(2), attempts.Load())

	require.NoError(t, router.Close())
	<-done
}

type memoryForgetRepository struct {
	mu          sync.Mutex
	tags        map[string]struct{}
	forgetCalls int
}

func newMemoryForgetRepository() *memoryForgetRepository {
	return &memoryForgetRepository{tags: make(map[string]struct{})}
}

func (r *memoryForgetRepository) IsDuplicate(_ context.Context, key string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, seen := r.tags[key]; seen {
		return true, nil
	}
	r.tags[key] = struct{}{}
	return false, nil
}

func (r *memoryForgetRepository) Forget(_ context.Context, key string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.tags, key)
	r.forgetCalls++
	return nil
}

type memoryRepositoryWithoutForget struct {
	mu   sync.Mutex
	tags map[string]struct{}
}

func (r *memoryRepositoryWithoutForget) IsDuplicate(_ context.Context, key string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, seen := r.tags[key]; seen {
		return true, nil
	}
	r.tags[key] = struct{}{}
	return false, nil
}

func TestDeduplicatorMiddleware_RepositoryWithoutForgetKeepsKeyOnError(t *testing.T) {
	t.Parallel()

	d := &middleware.Deduplicator{
		Repository: &memoryRepositoryWithoutForget{tags: make(map[string]struct{})},
		Timeout:    time.Second,
	}

	attempts := 0
	h := d.Middleware(func(msg *message.Message) ([]*message.Message, error) {
		attempts++
		return nil, errors.New("temporary failure")
	})

	_, err := h(message.NewMessage("first", []byte("no-forget")))
	require.Error(t, err)

	_, err = h(message.NewMessage("redelivery", []byte("no-forget")))
	require.NoError(t, err)
	assert.Equal(t, 1, attempts, "repositories without KeyForgetter still treat the redelivery as a duplicate")
}
