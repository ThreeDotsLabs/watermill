package message

import (
	"context"
	"fmt"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pkg/errors"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/internal"
	sync_internal "github.com/ThreeDotsLabs/watermill/pubsub/sync"
)

var (
	// ErrOutputInNoPublisherHandler happens when a handler func returned some messages in a no-publisher handler.
	// todo: maybe change the handler func signature in no-publisher handler so that there's no possibility for this
	ErrOutputInNoPublisherHandler = errors.New("returned output messages in a handler without publisher")

	// ErrDuplicateSubscriptionID happens when a subscription with the same ID already exists.
	ErrDuplicateSubscriptionID = errors.New("subscription ID already in use")

	// ErrUnknownSubscription happens when there is no subscription with the given ID.
	ErrUnknownSubscription = errors.New("unknown subscription")

	// ErrUnknownHandler happens when there is no handler with the given name in the catalog.
	ErrUnknownHandler = errors.New("unknown handler")

	// ErrPublisherRequired happens when a handler that can produce messages is selected for a subscription
	// without a publisher.
	ErrPublisherRequired = errors.New("handler requires a subscription with a publisher")

	// ErrHandlerInUse happens when a handler is removed from the catalog while a subscription uses it.
	ErrHandlerInUse = errors.New("handler is used by a subscription")
)

// HandlerFunc is function called when message is received.
//
// msg.Ack() is called automatically when HandlerFunc doesn't return error.
// When HandlerFunc returns error, msg.Nack() is called.
// When msg.Ack() was called in handler and HandlerFunc returns error,
// msg.Nack() will be not sent because Ack was already sent.
//
// HandlerFunc's are executed parallel when multiple messages was received
// (because msg.Ack() was sent in HandlerFunc or Subscriber supports multiple consumers).
type HandlerFunc func(msg *Message) ([]*Message, error)

// NoPublishHandlerFunc is HandlerFunc alternative, which doesn't produce any messages.
type NoPublishHandlerFunc func(msg *Message) error

// PassthroughHandler is a handler that passes the message unchanged from the subscriber to the publisher.
var PassthroughHandler HandlerFunc = func(msg *Message) ([]*Message, error) {
	return []*Message{msg}, nil
}

// HandlerMiddleware allows us to write something like decorators to HandlerFunc.
// It can execute something before handler (for example: modify consumed message)
// or after (modify produced messages, ack/nack on consumed message, handle errors, logging, etc.).
//
// It can be attached to the router by using `AddMiddleware` method.
//
// Example:
//
//	func ExampleMiddleware(h message.HandlerFunc) message.HandlerFunc {
//		return func(message *message.Message) ([]*message.Message, error) {
//			fmt.Println("executed before handler")
//			producedMessages, err := h(message)
//			fmt.Println("executed after handler")
//
//			return producedMessages, err
//		}
//	}
type HandlerMiddleware func(h HandlerFunc) HandlerFunc

// RouterPlugin is function which is executed on Router start.
type RouterPlugin func(*Router) error

// PublisherDecorator wraps the underlying Publisher, adding some functionality.
type PublisherDecorator func(pub Publisher) (Publisher, error)

// SubscriberDecorator wraps the underlying Subscriber, adding some functionality.
type SubscriberDecorator func(sub Subscriber) (Subscriber, error)

// RouterConfig holds the Router's configuration options.
type RouterConfig struct {
	// CloseTimeout determines how long router should work for handlers when closing.
	CloseTimeout time.Duration
}

func (c *RouterConfig) setDefaults() {
	if c.CloseTimeout == 0 {
		c.CloseTimeout = time.Second * 30
	}
}

// Validate returns Router configuration error, if any.
func (c RouterConfig) Validate() error {
	return nil
}

// NewRouter creates a new Router with given configuration.
func NewRouter(config RouterConfig, logger watermill.LoggerAdapter) (*Router, error) {
	config.setDefaults()
	if err := config.Validate(); err != nil {
		return nil, errors.Wrap(err, "invalid config")
	}

	return newRouter(config, logger), nil
}

// NewDefaultRouter creates a new Router with default configuration.
func NewDefaultRouter(logger watermill.LoggerAdapter) *Router {
	config := RouterConfig{}
	config.setDefaults()

	return newRouter(config, logger)
}

func newRouter(config RouterConfig, logger watermill.LoggerAdapter) *Router {
	if logger == nil {
		logger = watermill.NopLogger{}
	}

	return &Router{
		config: config,

		handlers: map[string]*handler{},
		catalog:  map[string]*catalogHandler{},

		handlersWg: &sync.WaitGroup{},

		runningHandlersWg:     &sync.WaitGroup{},
		runningHandlersWgLock: &sync.Mutex{},

		allHandlersStopped: make(chan struct{}),

		middlewaresLock: &sync.RWMutex{},
		handlersLock:    &sync.RWMutex{},
		catalogLock:     &sync.RWMutex{},

		closingInProgressCh: make(chan struct{}),
		closedCh:            make(chan struct{}),

		logger: logger,

		running: make(chan struct{}),
	}
}

type middleware struct {
	Handler HandlerMiddleware
	// subscription is the one the middleware was added to, nil for router level middlewares.
	// It's not the subscription's ID, as a later subscription can reuse it.
	subscription  *handler
	IsRouterLevel bool
}

// Router is responsible for handling messages from subscribers using provided handler functions.
//
// If the handler function returns a message, the message is published with the publisher.
// You can use middlewares to wrap handlers with common logic like logging, instrumentation, etc.
type Router struct {
	config RouterConfig

	middlewares     []middleware
	middlewaresLock *sync.RWMutex

	plugins []RouterPlugin

	// handlers are the router's subscriptions by ID.
	// The map is modified with both handlersLock and catalogLock held, so either of them is enough to read it.
	handlers     map[string]*handler
	handlersLock *sync.RWMutex

	// catalog holds the handlers that subscriptions can use, by name (protected by catalogLock).
	//
	// It has its own lock, as handlersLock is held while the router is closing and waiting for running messages.
	// With handlersLock, a handler function switching a subscription at that time would block until CloseTimeout.
	// When both locks are needed, handlersLock is locked first.
	catalog     map[string]*catalogHandler
	catalogLock *sync.RWMutex

	// publishers of started handlers, closed in Close() (protected by handlersLock)
	publishers []Publisher

	handlersWg *sync.WaitGroup

	runningHandlersWg     *sync.WaitGroup
	runningHandlersWgLock *sync.Mutex

	// A channel closed under handlersLock instead of handlersWg.Wait(): Wait panics with "WaitGroup is reused"
	// when AddHandler calls Add while the last handler is stopping.
	allHandlersStopped       chan struct{}
	allHandlersStoppedClosed bool

	closingInProgressCh chan struct{}
	closedCh            chan struct{}
	closed              bool
	closedLock          sync.Mutex

	logger watermill.LoggerAdapter

	publisherDecorators  []PublisherDecorator
	subscriberDecorators []SubscriberDecorator

	isRunning bool
	running   chan struct{}
}

// Logger returns the Router's logger.
func (r *Router) Logger() watermill.LoggerAdapter {
	return r.logger
}

// AddMiddleware adds a new middleware to the router.
//
// The order of middleware matters. Middleware added at the beginning is executed first.
func (r *Router) AddMiddleware(m ...HandlerMiddleware) {
	r.logger.Debug("Adding middleware", watermill.LogFields{"count": fmt.Sprintf("%d", len(m))})

	r.addRouterLevelMiddleware(m...)
}

func (r *Router) addRouterLevelMiddleware(m ...HandlerMiddleware) {
	r.middlewaresLock.Lock()
	defer r.middlewaresLock.Unlock()
	for _, handlerMiddleware := range m {
		middleware := middleware{
			Handler:       handlerMiddleware,
			IsRouterLevel: true,
		}
		r.middlewares = append(r.middlewares, middleware)
	}
}

func (r *Router) addHandlerLevelMiddleware(subscription *handler, m ...HandlerMiddleware) {
	r.middlewaresLock.Lock()
	defer r.middlewaresLock.Unlock()
	for _, handlerMiddleware := range m {
		middleware := middleware{
			Handler:       handlerMiddleware,
			subscription:  subscription,
			IsRouterLevel: false,
		}
		r.middlewares = append(r.middlewares, middleware)
	}
}

func (r *Router) removeHandlerLevelMiddlewares(subscription *handler) {
	r.middlewaresLock.Lock()
	defer r.middlewaresLock.Unlock()

	r.middlewares = slices.DeleteFunc(r.middlewares, func(m middleware) bool {
		return m.subscription == subscription
	})
}

// AddPlugin adds a new plugin to the router.
// Plugins are executed during startup of the router.
//
// A plugin can, for example, close the router after SIGINT or SIGTERM is sent to the process (SignalsHandler plugin).
func (r *Router) AddPlugin(p ...RouterPlugin) {
	r.logger.Debug("Adding plugins", watermill.LogFields{"count": fmt.Sprintf("%d", len(p))})

	r.plugins = append(r.plugins, p...)
}

// AddPublisherDecorators wraps the router's Publisher.
// The first decorator is the innermost, i.e. calls the original publisher.
func (r *Router) AddPublisherDecorators(dec ...PublisherDecorator) {
	r.logger.Debug("Adding publisher decorators", watermill.LogFields{"count": fmt.Sprintf("%d", len(dec))})

	r.publisherDecorators = append(r.publisherDecorators, dec...)
}

// AddSubscriberDecorators wraps the router's Subscriber.
// The first decorator is the innermost, i.e. calls the original subscriber.
func (r *Router) AddSubscriberDecorators(dec ...SubscriberDecorator) {
	r.logger.Debug("Adding subscriber decorators", watermill.LogFields{"count": fmt.Sprintf("%d", len(dec))})

	r.subscriberDecorators = append(r.subscriberDecorators, dec...)
}

// Handlers returns all handlers from the catalog: the registered ones and the ones added together with a subscription.
func (r *Router) Handlers() map[string]HandlerFunc {
	r.catalogLock.RLock()
	defer r.catalogLock.RUnlock()

	handlers := map[string]HandlerFunc{}

	for handlerName, handler := range r.catalog {
		handlers[handlerName] = handler.handlerFunc
	}

	return handlers
}

// DuplicateHandlerNameError happens when you try to add a second handler with the same name.
// RegisterHandler and RegisterConsumerHandler return it, AddHandler and AddConsumerHandler send it in a panic.
type DuplicateHandlerNameError struct {
	HandlerName string
}

func (d DuplicateHandlerNameError) Error() string {
	return fmt.Sprintf("handler with name %s already exists", d.HandlerName)
}

// catalogHandler is a handler that subscriptions can use.
type catalogHandler struct {
	name        string
	handlerFunc HandlerFunc

	// isConsumer is true for handlers that don't produce messages, so they don't need a publisher.
	isConsumer bool
}

func newConsumerCatalogHandler(name string, handlerFunc NoPublishHandlerFunc) *catalogHandler {
	return &catalogHandler{
		name: name,
		handlerFunc: func(msg *Message) ([]*Message, error) {
			return nil, handlerFunc(msg)
		},
		isConsumer: true,
	}
}

// RegisterHandler adds a handler to the catalog, without subscribing to any topic.
// Use the handler in subscriptions with AddSubscription and SetSubscriptionHandler.
//
// name must be unique among all handlers in the catalog, otherwise DuplicateHandlerNameError is returned.
func (r *Router) RegisterHandler(name string, fn HandlerFunc) error {
	return r.registerHandler(&catalogHandler{name: name, handlerFunc: fn})
}

// RegisterConsumerHandler adds a handler that does not return any messages to the catalog,
// without subscribing to any topic.
// It can be used in subscriptions with and without a publisher.
//
// name must be unique among all handlers in the catalog, otherwise DuplicateHandlerNameError is returned.
func (r *Router) RegisterConsumerHandler(name string, fn NoPublishHandlerFunc) error {
	return r.registerHandler(newConsumerCatalogHandler(name, fn))
}

func (r *Router) registerHandler(newHandler *catalogHandler) error {
	r.logger.Info("Registering handler", watermill.LogFields{
		"handler_name": newHandler.name,
	})

	r.catalogLock.Lock()
	defer r.catalogLock.Unlock()

	if _, ok := r.catalog[newHandler.name]; ok {
		return DuplicateHandlerNameError{newHandler.name}
	}

	r.catalog[newHandler.name] = newHandler

	return nil
}

// UnregisterHandler removes a handler from the catalog.
//
// A handler that a subscription uses can't be removed until the subscription switches to another one or stops,
// otherwise ErrHandlerInUse is returned. Handlers added with AddHandler and AddConsumerHandler are used by their own
// subscription, and are removed when it stops.
func (r *Router) UnregisterHandler(name string) error {
	r.logger.Info("Unregistering handler", watermill.LogFields{
		"handler_name": name,
	})

	// Subscriptions select handlers and stop with catalogLock held, so none of them can start using the handler
	// before it's removed.
	r.catalogLock.Lock()
	defer r.catalogLock.Unlock()

	handler, ok := r.catalog[name]
	if !ok {
		return errors.Wrapf(ErrUnknownHandler, "cannot unregister handler %s", name)
	}

	for id, h := range r.handlers {
		if h.selected.Load() == handler {
			return errors.Wrapf(ErrHandlerInUse, "cannot unregister handler %s used by subscription %s", name, id)
		}
	}

	delete(r.catalog, name)

	return nil
}

// AddSubscription adds a new subscription that processes messages with a handler from the catalog.
// The handler can be changed later with SetSubscriptionHandler.
//
// id must be unique among all subscriptions, including the ones added by AddHandler and AddConsumerHandler.
//
// publisher can be nil if the subscription uses only consumer handlers.
//
// If subscription is added while router is already running, you need to explicitly call RunHandlers().
func (r *Router) AddSubscription(
	id string,
	subscribeTopic string,
	subscriber Subscriber,
	publishTopic string,
	publisher Publisher,
	handlerName string,
) (*Handler, error) {
	r.logger.Info("Adding subscription", watermill.LogFields{
		"subscription_id": id,
		"handler_name":    handlerName,
		"topic":           subscribeTopic,
	})

	r.handlersLock.Lock()
	defer r.handlersLock.Unlock()

	r.catalogLock.Lock()
	defer r.catalogLock.Unlock()

	if _, ok := r.handlers[id]; ok {
		return nil, errors.Wrapf(ErrDuplicateSubscriptionID, "cannot add subscription %s", id)
	}

	selected, err := r.selectHandler(handlerName, hasPublisher(publisher))
	if err != nil {
		return nil, errors.Wrapf(err, "cannot use handler %s in subscription %s", handlerName, id)
	}

	return r.addSubscription(id, subscribeTopic, subscriber, publishTopic, publisher, selected), nil
}

// SetSubscriptionHandler changes the handler of a subscription to another one from the catalog.
// id is the ID passed to AddSubscription, or the handler name passed to AddHandler or AddConsumerHandler.
//
// The subscription is not stopped, and its publisher and middlewares (with their state) stay the same.
//
// SetSubscriptionHandler doesn't wait for messages that are being processed: they are finished by the previous handler.
// Messages delivered after it returns are processed by the new one.
//
// The handler is chosen once for each received message, and the message keeps it through middlewares, also when they
// replace its context. When a middleware passes on another message instead, the handler is taken from that message's
// context, so msg.CopyWithContext() keeps it, and msg.Copy() gets the subscription's current handler.
func (r *Router) SetSubscriptionHandler(id string, handlerName string) error {
	return r.SetSubscriptionsHandler([]string{id}, handlerName)
}

// SetSubscriptionsHandler changes the handler of several subscriptions at once, as SetSubscriptionHandler does for one.
// Either all of them are switched, or none is and the error for the first one that can't be switched is returned.
//
// The subscriptions are checked and switched with catalogLock held, so no other change to the catalog or to the
// subscriptions can happen between the check and the switch, and nothing sees only some of them switched.
func (r *Router) SetSubscriptionsHandler(ids []string, handlerName string) error {
	r.logger.Info("Setting subscriptions handler", watermill.LogFields{
		"subscription_ids": ids,
		"handler_name":     handlerName,
	})

	r.catalogLock.Lock()
	defer r.catalogLock.Unlock()

	subscriptions := make([]*handler, 0, len(ids))
	var selected *catalogHandler
	for _, id := range ids {
		h, ok := r.handlers[id]
		if !ok {
			return errors.Wrapf(ErrUnknownSubscription, "cannot set handler of subscription %s", id)
		}

		var err error
		selected, err = r.selectHandler(handlerName, h.hasPublisher)
		if err != nil {
			return errors.Wrapf(err, "cannot use handler %s in subscription %s", handlerName, id)
		}

		subscriptions = append(subscriptions, h)
	}

	for _, h := range subscriptions {
		h.selected.Store(selected)
	}

	return nil
}

// selectHandler returns the handler from the catalog, if a subscription with or without a publisher can use it.
// It must be called with catalogLock held.
func (r *Router) selectHandler(handlerName string, hasPublisher bool) (*catalogHandler, error) {
	selected, ok := r.catalog[handlerName]
	if !ok {
		return nil, ErrUnknownHandler
	}
	if !selected.isConsumer && !hasPublisher {
		return nil, ErrPublisherRequired
	}

	return selected, nil
}

// AddHandler adds a new handler.
//
// handlerName must be unique. It is the name of the handler in the catalog and the ID of its subscription.
// The handler is removed from the catalog when the subscription stops.
//
// subscribeTopic is a topic from which handler will receive messages.
//
// publishTopic is a topic to which router will produce messages returned by handlerFunc.
// When handler needs to publish to multiple topics,
// it is recommended to use AddConsumerHandler and inject a Publisher or implement middleware
// which will catch messages and publish to topic based on metadata for example.
//
// If handler is added while router is already running, you need to explicitly call RunHandlers().
func (r *Router) AddHandler(
	handlerName string,
	subscribeTopic string,
	subscriber Subscriber,
	publishTopic string,
	publisher Publisher,
	handlerFunc HandlerFunc,
) *Handler {
	return r.addHandler(subscribeTopic, subscriber, publishTopic, publisher, &catalogHandler{
		name:        handlerName,
		handlerFunc: handlerFunc,
	})
}

// addHandler adds a handler to the catalog together with a subscription that uses it.
func (r *Router) addHandler(
	subscribeTopic string,
	subscriber Subscriber,
	publishTopic string,
	publisher Publisher,
	newHandler *catalogHandler,
) *Handler {
	r.logger.Info("Adding handler", watermill.LogFields{
		"handler_name": newHandler.name,
		"topic":        subscribeTopic,
	})

	r.handlersLock.Lock()
	defer r.handlersLock.Unlock()

	r.catalogLock.Lock()
	defer r.catalogLock.Unlock()

	if _, ok := r.catalog[newHandler.name]; ok {
		panic(DuplicateHandlerNameError{newHandler.name})
	}
	if _, ok := r.handlers[newHandler.name]; ok {
		panic(errors.Wrapf(ErrDuplicateSubscriptionID, "cannot add handler %s", newHandler.name))
	}

	r.catalog[newHandler.name] = newHandler

	h := r.addSubscription(newHandler.name, subscribeTopic, subscriber, publishTopic, publisher, newHandler)
	h.handler.addedCatalogHandler = newHandler

	return h
}

// addSubscription adds a subscription with an unused ID.
// It must be called with handlersLock and catalogLock held.
func (r *Router) addSubscription(
	id string,
	subscribeTopic string,
	subscriber Subscriber,
	publishTopic string,
	publisher Publisher,
	selected *catalogHandler,
) *Handler {
	if publisher == nil {
		publisher = disabledPublisher{}
	}

	publisherName, subscriberName := internal.StructName(publisher), internal.StructName(subscriber)

	newHandler := &handler{
		name:   id,
		logger: r.logger,

		subscriber:     subscriber,
		subscribeTopic: subscribeTopic,
		subscriberName: subscriberName,

		publisher:     publisher,
		publishTopic:  publishTopic,
		publisherName: publisherName,
		hasPublisher:  hasPublisher(publisher),

		runningHandlersWg:     r.runningHandlersWg,
		runningHandlersWgLock: r.runningHandlersWgLock,

		messagesCh:     nil,
		routersCloseCh: r.closingInProgressCh,

		startedCh: make(chan struct{}),
		stopped:   make(chan struct{}),
	}

	newHandler.selected.Store(selected)

	r.handlersWg.Add(1)
	r.handlers[id] = newHandler

	return &Handler{
		router:  r,
		handler: newHandler,
	}
}

// AddConsumerHandler adds a new handler that does not return any messages.
// It can publish messages by directly using a Publisher.
//
// handlerName must be unique. It is the name of the handler in the catalog and the ID of its subscription.
// The handler is removed from the catalog when the subscription stops.
//
// subscribeTopic is a topic from which handler will receive messages.
//
// subscriber is Subscriber from which messages will be consumed.
//
// If handler is added while router is already running, you need to explicitly call RunHandlers().
func (r *Router) AddConsumerHandler(
	handlerName string,
	subscribeTopic string,
	subscriber Subscriber,
	handlerFunc NoPublishHandlerFunc,
) *Handler {
	return r.addHandler(
		subscribeTopic,
		subscriber,
		"",
		disabledPublisher{},
		newConsumerCatalogHandler(handlerName, handlerFunc),
	)
}

// AddNoPublisherHandler adds a new handler.
// This handler cannot return messages.
//
// handlerName must be unique. It is the name of the handler in the catalog and the ID of its subscription.
// The handler is removed from the catalog when the subscription stops.
//
// subscribeTopic is a topic from which handler will receive messages.
//
// subscriber is Subscriber from which messages will be consumed.
//
// If handler is added while router is already running, you need to explicitly call RunHandlers().
//
// Deprecated: use AddConsumerHandler instead.
func (r *Router) AddNoPublisherHandler(
	handlerName string,
	subscribeTopic string,
	subscriber Subscriber,
	handlerFunc NoPublishHandlerFunc,
) *Handler {
	return r.AddConsumerHandler(handlerName, subscribeTopic, subscriber, handlerFunc)
}

// Run runs all plugins and handlers and starts subscribing to provided topics.
// This call is blocking while the router is running.
//
// When all handlers have stopped (for example, because subscriptions were closed), the router will also stop.
//
// To stop Run() you should call Close() on the router.
//
// ctx will be propagated to all subscribers.
//
// When all handlers are stopped (for example: because of closed connection), Run() will be also stopped.
func (r *Router) Run(ctx context.Context) (err error) {
	if r.isRunning {
		return errors.New("router is already running")
	}
	r.isRunning = true

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	r.logger.Debug("Loading plugins", nil)
	for _, plugin := range r.plugins {
		if err := plugin(r); err != nil {
			return errors.Wrapf(err, "cannot initialize plugin %v", plugin)
		}
	}

	r.watchAllHandlersStopped(ctx)

	if err := r.RunHandlers(ctx); err != nil {
		return err
	}

	close(r.running)

	<-r.closingInProgressCh
	cancel()

	r.logger.Info("Waiting for messages", watermill.LogFields{
		"timeout": r.config.CloseTimeout,
	})

	<-r.closedCh

	r.logger.Info("All messages processed", nil)

	return nil
}

// RunHandlers runs all handlers that were added after Run().
// RunHandlers is idempotent, so can be called multiple times safely.
func (r *Router) RunHandlers(ctx context.Context) error {
	if !r.isRunning {
		return errors.New("you can't call RunHandlers on non-running router")
	}

	r.handlersLock.Lock()
	defer r.handlersLock.Unlock()

	r.logger.Info("Running router handlers", watermill.LogFields{"count": len(r.handlers)})

	for name, h := range r.handlers {

		if h.started {
			continue
		}

		undecoratedPublisher := h.publisher
		if err := r.decorateHandlerPublisher(h); err != nil {
			return errors.Wrapf(err, "could not decorate publisher of handler %s", name)
		}
		if err := r.decorateHandlerSubscriber(h); err != nil {
			return errors.Wrapf(err, "could not decorate subscriber of handler %s", name)
		}

		logger := r.logger.With(watermill.LogFields{
			"subscriber_name": h.name,
			"topic":           h.subscribeTopic,
		})

		logger.Debug("Subscribing to topic", nil)

		ctx, cancel := context.WithCancel(ctx)

		messages, err := h.subscriber.Subscribe(ctx, h.subscribeTopic)
		if err != nil {
			cancel()
			return errors.Wrapf(err, "cannot subscribe topic %s", h.subscribeTopic)
		}

		h.messagesCh = messages
		// stopFn is set before startedCh is closed, so Stop can be called as soon as Started is closed
		h.stopFn = cancel
		h.started = true
		close(h.startedCh)

		r.rememberPublisherToClose(undecoratedPublisher, h.publisher)

		go func() {
			defer cancel()

			r.middlewaresLock.Lock()
			middlewares := append([]middleware{}, r.middlewares...)
			r.middlewaresLock.Unlock()

			h.run(ctx, middlewares)

			r.handlersWg.Done()
			logger.Info("Subscriber stopped", nil)

			r.handlersLock.Lock()
			r.catalogLock.Lock()
			delete(r.handlers, name)
			// The handler may have been unregistered, and its name used again for another one.
			if h.addedCatalogHandler != nil && r.catalog[name] == h.addedCatalogHandler {
				delete(r.catalog, name)
			}
			r.catalogLock.Unlock()
			if len(r.handlers) == 0 && !r.allHandlersStoppedClosed {
				close(r.allHandlersStopped)
				r.allHandlersStoppedClosed = true
			}
			r.handlersLock.Unlock()

			r.removeHandlerLevelMiddlewares(h)

			logger.Trace("Removed subscriber from r.handlers", nil)

			// The handler is reported as stopped only after it has finished processing the messages it received.
			// This wait is after handlersWg.Done(), so a handler function that never returns doesn't keep the router
			// from closing when all subscriptions end (Close waits for running messages with CloseTimeout).
			h.runningMessagesWg.Wait()

			close(h.stopped)
		}()
	}
	return nil
}

// watchAllHandlersStopped closes router when all handlers have stopped,
// (for example, because for example all subscriptions are closed)
func (r *Router) watchAllHandlersStopped(ctx context.Context) {
	go func() {
		// allHandlersStopped is closed only when a handler is removed, so a router started without handlers
		// keeps running until the handlers added later have stopped.
		select {
		case <-r.allHandlersStopped:
		case <-r.closedCh:
			return
		}

		if r.IsClosed() {
			r.logger.Trace("watchAllHandlersStopped: already closed", nil)
			// already closed
			return
		}

		// Only log an error if the context was not canceled, but handlers were stopped.
		select {
		case <-ctx.Done():
		default:
			r.logger.Error("All handlers stopped, closing router", errors.New("all router handlers stopped"), nil)
		}

		if err := r.Close(); err != nil {
			r.logger.Error("Cannot close router", err, nil)
		}
	}()
}

// Running is closed when router is running.
// In other words: you can wait till router is running using
//
//	fmt.Println("Starting router")
//	go r.Run(ctx)
//	<- r.Running()
//	fmt.Println("Router is running")
//
// Warning: for historical reasons, this channel is not aware of router closing - the channel will be closed if the router has been running and closed.
func (r *Router) Running() chan struct{} {
	return r.running
}

// IsRunning returns true when router is running.
//
// Warning: for historical reasons, this method is not aware of router closing.
// If you want to know if the router was closed, use IsClosed.
func (r *Router) IsRunning() bool {
	select {
	case <-r.running:
		return true
	default:
		return false
	}
}

// Close gracefully closes the router with a timeout provided in the configuration.
//
// Publishers of the handlers are closed after all handlers have finished processing messages
// (or after the timeout), so messages produced by the running handlers can still be published.
func (r *Router) Close() error {
	r.closedLock.Lock()
	defer r.closedLock.Unlock()

	r.handlersLock.Lock()
	defer r.handlersLock.Unlock()

	if r.closed {
		r.logger.Debug("Already closed", nil)
		return nil
	}

	r.logger.Debug("Running Close()", nil)
	r.closed = true

	r.logger.Info("Closing router", nil)
	defer r.logger.Info("Router closed", nil)

	close(r.closingInProgressCh)
	defer close(r.closedCh)

	closeDeadline := time.Now().Add(r.config.CloseTimeout)

	timedout := r.waitForHandlers()

	// Publishers are closed even if the timeout was reached, as this is the last chance to close them.
	if r.closePublishers(time.Until(closeDeadline)) {
		timedout = true
	}

	if timedout {
		return errors.New("router close timeout")
	}

	return nil
}

func (r *Router) waitForHandlers() bool {
	var waitGroup sync.WaitGroup
	waitGroup.Add(1)
	go func() {
		defer waitGroup.Done()

		// The message loops add received messages to runningHandlersWg, so they must end first.
		// Otherwise, a message received after runningHandlersWg.Wait() returned wouldn't be waited for.
		r.handlersWg.Wait()

		r.runningHandlersWgLock.Lock()
		defer r.runningHandlersWgLock.Unlock()

		r.runningHandlersWg.Wait()
	}()
	return sync_internal.WaitGroupTimeout(&waitGroup, r.config.CloseTimeout)
}

// rememberPublisherToClose remembers the handler's publisher, so it's closed when the router is closed.
// publisher is the one passed to AddHandler, decoratedPublisher is the one used by the handler.
//
// The publisher of each handler is remembered, also when it's shared with other handlers,
// so a shared publisher is closed once per handler.
// Consumer handlers have no publisher, so nothing is remembered for them.
func (r *Router) rememberPublisherToClose(publisher Publisher, decoratedPublisher Publisher) {
	if decoratedPublisher == nil {
		return
	}
	if _, ok := publisher.(disabledPublisher); ok {
		return
	}

	r.publishers = append(r.publishers, decoratedPublisher)
}

// closePublishers closes publishers of all started handlers, including handlers that were stopped earlier.
// Publishers are often shared between handlers, so they are not closed when a single handler stops.
// It returns true when the publishers were not closed within the timeout.
func (r *Router) closePublishers(timeout time.Duration) bool {
	var waitGroup sync.WaitGroup
	for _, publisher := range r.publishers {
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()

			r.logger.Debug("Waiting for publisher to close", nil)
			if err := publisher.Close(); err != nil {
				r.logger.Error("Failed to close publisher", err, nil)
			}
			r.logger.Debug("Publisher closed", nil)
		}()
	}

	return sync_internal.WaitGroupTimeout(&waitGroup, timeout)
}

func (r *Router) IsClosed() bool {
	r.closedLock.Lock()
	defer r.closedLock.Unlock()

	return r.closed
}

type handler struct {
	// name is the ID of the subscription. The name of the handler that processes messages is in selected.
	name   string
	logger watermill.LoggerAdapter

	subscriber     Subscriber
	subscribeTopic string
	subscriberName string

	publisher     Publisher
	publishTopic  string
	publisherName string
	// hasPublisher is kept separately, as publisher is replaced with a decorated one when the subscription starts.
	hasPublisher bool

	// selected is the handler for newly received messages.
	selected atomic.Pointer[catalogHandler]
	// messagesInProgress has the handler chosen for each message that is being processed (*Message to
	// *catalogHandler). Unlike the message's context, middlewares can't replace it.
	messagesInProgress sync.Map
	// addedCatalogHandler is the handler added to the catalog together with this subscription, if any.
	addedCatalogHandler *catalogHandler

	runningHandlersWg     *sync.WaitGroup
	runningHandlersWgLock *sync.Mutex

	// runningMessagesWg tracks messages that this handler is still processing.
	runningMessagesWg sync.WaitGroup

	messagesCh <-chan *Message

	started   bool
	startedCh chan struct{}

	stopFn         context.CancelFunc
	stopped        chan struct{}
	routersCloseCh chan struct{}
}

func (h *handler) run(ctx context.Context, middlewares []middleware) {
	h.logger.Info("Starting handler", watermill.LogFields{
		"subscriber_name": h.name,
		"topic":           h.subscribeTopic,
	})

	// Middlewares wrap handleWithSelected instead of a specific handler, so they are not recreated (and don't lose
	// their state) when the handler is switched.
	middlewareHandler := HandlerFunc(h.handleWithSelected)
	// first added middlewares should be executed first (so should be at the top of call stack)
	for i := len(middlewares) - 1; i >= 0; i-- {
		currentMiddleware := middlewares[i]
		isValidHandlerLevelMiddleware := currentMiddleware.subscription == h
		if currentMiddleware.IsRouterLevel || isValidHandlerLevelMiddleware {
			middlewareHandler = currentMiddleware.Handler(middlewareHandler)
		}
	}

	go h.handleClose(ctx)

	for msg := range h.messagesCh {
		h.runningHandlersWgLock.Lock()
		h.runningHandlersWg.Add(1)
		h.runningHandlersWgLock.Unlock()

		h.runningMessagesWg.Add(1)

		go h.handleMessage(msg, middlewareHandler)
	}

	// The publisher is not closed here, as it can be shared with other handlers that are still running.
	// It's closed when the router is closed, after all handlers have finished processing messages.
	h.logger.Debug("Router handler stopped", nil)
}

// Handler handles Messages.
type Handler struct {
	router  *Router
	handler *handler
}

// AddMiddleware adds new middleware to the specified handler in the router.
//
// The order of middleware matters. Middleware added at the beginning is executed first.
func (h *Handler) AddMiddleware(m ...HandlerMiddleware) {
	handler := h.handler
	handler.logger.Debug("Adding middleware to handler", watermill.LogFields{
		"count":       fmt.Sprintf("%d", len(m)),
		"handlerName": handler.name,
	})

	h.router.addHandlerLevelMiddleware(handler, m...)
}

// Started returns channel which is stopped when handler is running.
func (h *Handler) Started() chan struct{} {
	return h.handler.startedCh
}

// Stop stops the handler.
// Stop is asynchronous.
// You can check if handler was stopped with Stopped() function.
// Stopped() is closed only after the handler's function returns, so when Stop is called
// from the handler's own function, don't wait for Stopped() there: it would block forever.
//
// Stop doesn't close the handler's publisher, as it can be shared with other handlers.
// The publisher is closed when the router is closed.
func (h *Handler) Stop() {
	if !h.handler.started {
		panic("handler is not started")
	}

	h.handler.stopFn()
}

// Stopped returns channel which is stopped when handler did stop.
// It's closed after the handler has finished processing the messages it received,
// so it must not be awaited from the handler's own function.
func (h *Handler) Stopped() chan struct{} {
	return h.handler.stopped
}

// decorateHandlerPublisher applies the decorator chain to handler's publisher.
// They are applied in reverse order, so that the later decorators use the result of former ones.
func (r *Router) decorateHandlerPublisher(h *handler) error {
	var err error
	pub := h.publisher
	for i := len(r.publisherDecorators) - 1; i >= 0; i-- {
		decorator := r.publisherDecorators[i]
		pub, err = decorator(pub)
		if err != nil {
			return errors.Wrap(err, "could not apply publisher decorator")
		}
	}
	r.handlers[h.name].publisher = pub
	return nil
}

// decorateHandlerSubscriber applies the decorator chain to handler's subscriber.
// They are applied in regular order, so that the later decorators use the result of former ones.
func (r *Router) decorateHandlerSubscriber(h *handler) error {
	var err error
	sub := h.subscriber

	// add values to message context to subscriber
	// it goes before other decorators, so that they may take advantage of these values
	messageTransform := func(msg *Message) {
		if msg != nil {
			h.addHandlerContext(h.selected.Load().name, msg)
		}
	}
	sub, err = MessageTransformSubscriberDecorator(messageTransform)(sub)
	if err != nil {
		return errors.Wrapf(err, "cannot wrap subscriber with context decorator")
	}

	for _, decorator := range r.subscriberDecorators {
		sub, err = decorator(sub)
		if err != nil {
			return errors.Wrap(err, "could not apply subscriber decorator")
		}
	}
	r.handlers[h.name].subscriber = sub
	return nil
}

// addHandlerContext enriches the context with values that are relevant within this handler's context.
func (h *handler) addHandlerContext(handlerName string, messages ...*Message) {
	for i, msg := range messages {
		ctx := msg.Context()

		if handlerName != "" {
			ctx = context.WithValue(ctx, handlerNameKey, handlerName)
		}
		if h.publisherName != "" {
			ctx = context.WithValue(ctx, publisherNameKey, h.publisherName)
		}
		if h.subscriberName != "" {
			ctx = context.WithValue(ctx, subscriberNameKey, h.subscriberName)
		}
		if h.subscribeTopic != "" {
			ctx = context.WithValue(ctx, subscribeTopicKey, h.subscribeTopic)
		}
		if h.publishTopic != "" {
			ctx = context.WithValue(ctx, publishTopicKey, h.publishTopic)
		}
		messages[i].SetContext(ctx)
	}
}

func (h *handler) handleClose(ctx context.Context) {
	closeSubscriber := func() {
		h.logger.Debug("Waiting for subscriber to close", nil)
		if err := h.subscriber.Close(); err != nil {
			h.logger.Error("Failed to close subscriber", err, nil)
		}
		h.logger.Debug("Subscriber closed", nil)
	}

	select {
	case <-h.routersCloseCh:
		closeSubscriber()
	case <-ctx.Done():
		// ctx.Done can race with routersCloseCh during a router-wide close:
		// Router.Close closes routersCloseCh, then Router.Run cancels the parent ctx,
		// and the select picks whichever fires first. If routersCloseCh is also closed
		// here, this is a router-wide close and the subscriber must be closed —
		// otherwise it's Handler.Stop() and the subscriber may be shared.
		select {
		case <-h.routersCloseCh:
			closeSubscriber()
		default:
		}
	}
	h.stopFn()
}

func (h *handler) handleMessage(msg *Message, handler HandlerFunc) {
	defer h.runningHandlersWg.Done()
	defer h.runningMessagesWg.Done()

	// The handler is chosen once per message, so switching it doesn't affect messages that are already in middlewares.
	selected := h.selected.Load()
	h.messagesInProgress.Store(msg, selected)
	defer h.messagesInProgress.Delete(msg)
	msg.SetContext(h.contextWithSelectedHandler(msg.Context(), selected))

	msgFields := watermill.LogFields{"message_uuid": msg.UUID, "handler_name": selected.name}

	defer func() {
		if recovered := recover(); recovered != nil {
			h.logger.Error(
				"Panic recovered in handler. Stack: "+string(debug.Stack()),
				errors.Errorf("%s", recovered),
				msgFields,
			)
			msg.Nack()
		}
	}()

	h.logger.Trace("Received message", msgFields)

	producedMessages, err := handler(msg)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			h.logger.Error("Handler returned error", err, msgFields)
		}
		msg.Nack()
		return
	}

	h.addHandlerContext(selected.name, producedMessages...)

	if err := h.publishProducedMessages(producedMessages, msgFields); err != nil {
		h.logger.Error("Publishing produced messages failed", err, nil)
		msg.Nack()
		return
	}

	msg.Ack()
	h.logger.Trace("Message acked", msgFields)
}

// handleWithSelected calls the handler that was chosen for the message before it was passed to middlewares.
func (h *handler) handleWithSelected(msg *Message) ([]*Message, error) {
	selected := h.selectedForMessage(msg)

	if inCtx, _ := h.selectedHandlerFromCtx(msg.Context()); inCtx != selected {
		// a middleware replaced the message's context, so the handler would not find its name there
		msg.SetContext(h.contextWithSelectedHandler(msg.Context(), selected))
	}

	return selected.handlerFunc(msg)
}

func (h *handler) selectedForMessage(msg *Message) *catalogHandler {
	if selected, ok := h.messagesInProgress.Load(msg); ok {
		return selected.(*catalogHandler)
	}

	// a middleware passed on another message, which has the chosen handler only if it has the received message's context
	if selected, ok := h.selectedHandlerFromCtx(msg.Context()); ok {
		return selected
	}

	return h.selected.Load()
}

func (h *handler) publishProducedMessages(producedMessages Messages, msgFields watermill.LogFields) error {
	if len(producedMessages) == 0 {
		return nil
	}

	if h.publisher == nil {
		return ErrOutputInNoPublisherHandler
	}

	h.logger.Trace("Sending produced messages", msgFields.Add(watermill.LogFields{
		"produced_messages_count": len(producedMessages),
		"publish_topic":           h.publishTopic,
	}))

	if err := h.publisher.Publish(h.publishTopic, producedMessages...); err != nil {
		h.logger.Error("Cannot publish messages", err, msgFields.Add(watermill.LogFields{
			"not_sent_message": fmt.Sprintf("%#v", producedMessages),
		}))

		return err
	}

	return nil
}

// hasPublisher returns false when publisher, as passed to the router (not decorated), can't publish messages.
func hasPublisher(publisher Publisher) bool {
	_, disabled := publisher.(disabledPublisher)
	return publisher != nil && !disabled
}

type disabledPublisher struct{}

func (disabledPublisher) Publish(topic string, messages ...*Message) error {
	return ErrOutputInNoPublisherHandler
}

func (disabledPublisher) Close() error {
	return nil
}
