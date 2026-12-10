+++
title = "Router"
description = "The Magic Glue of Watermill"
date = 2018-12-05T12:48:04+01:00
weight = -850
draft = false
bref = "The Magic Glue of Watermill"
toc = true
+++

[*Publishers and Subscribers*]({{< ref "/docs/pub-sub" >}}) are rather low-level parts of Watermill.
In production use, you'd usually want to use a high-level interface and features like [correlation, metrics, poison queue, retrying, throttling, etc.]({{< ref "/docs/messages-router#middleware" >}}).

You also might not want to send an Ack when processing was successful. Sometimes, you'd like to send a message after processing of another message finishes.

To handle these requirements, there is a component named **Router**.

<img src="/img/watermill-router.svg" alt="Watermill Router" style="width:100%; background-color: white; padding: ;">

## Configuration

{{% load-snippet-partial file="src-link/message/router.go" first_line_contains="type RouterConfig struct {" last_line_contains="RouterConfig) Validate()" padding_after="2" %}}

## Handler

At the beginning you need to implement `HandlerFunc`:

{{% load-snippet-partial file="src-link/message/router.go" first_line_contains="// HandlerFunc is" last_line_contains="type HandlerFunc func" padding_after="1" %}}

Next, you have to add a new handler with `Router.AddHandler`:

{{% load-snippet-partial file="src-link/message/router.go" first_line_contains="// AddHandler" last_line_contains=") *Handler {" padding_after="0" %}}

See an example usage from [Getting Started]({{< ref "/learn/getting-started#using-messages-router" >}}):
{{% load-snippet-partial file="src-link/_examples/basic/3-router/main.go" first_line_contains="// AddHandler returns a handler" last_line_contains="return h(message)" padding_after="3" %}}

## Consumer handler

Not every handler will produce new messages. You can add this kind of handler by using `Router.AddConsumerHandler`:

{{% load-snippet-partial file="src-link/message/router.go" first_line_contains="// AddConsumerHandler" last_line_contains=") *Handler {" padding_after="0" %}}

## Ack

By default, `msg.Ack()` is called when `HandlerFunc` doesn't return an error. If an error is returned, `msg.Nack()` will be called.
Because of this, you don't have to call `msg.Ack()` or `msg.Nack()` after a message is processed (you can if you want, of course).

## Producing messages

When returning multiple messages from a handler, be aware that most Publisher implementations don't support [atomic publishing of messages]({{< ref "/docs/pub-sub#publishing-multiple-messages" >}}). It may end up producing only some messages and sending `msg.Nack()` if the broker or the storage are not available.

If it is an issue, consider publishing just one message with each handler.

## Running the Router

To run the Router, you need to call `Run()`.

{{% load-snippet-partial file="src-link/message/router.go" first_line_contains="// Run" last_line_contains="func (r *Router) Run(ctx context.Context) (err error) {" padding_after="0" %}}

### Ensuring that the Router is running

It can be useful to know if the router is running. You can use the `Running()` method for this. 

{{% load-snippet-partial file="src-link/message/router.go" first_line_contains="// Running" last_line_contains="func (r *Router) Running()" padding_after="0" %}}

You can also use `IsRunning` function, that returns bool:

{{% load-snippet-partial file="src-link/message/router.go" first_line_contains="// IsRunning" last_line_contains="func (r *Router) IsRunning()" padding_after="0" %}}

### Closing the Router

To close the Router, you need to call `Close()`.

{{% load-snippet-partial file="src-link/message/router.go" first_line_contains="// Close gracefully" last_line_contains="func (r *Router) Close()" padding_after="1" %}}

`Close()` will close all subscribers, wait for all handlers to finish, and then close all publishers,
so messages produced by handlers that were still running can be published.

`Close()` will wait for a timeout configured in `RouterConfig.CloseTimeout`.
If the timeout is reached, `Close()` will return an error. The publishers are closed in this case as well.

## Adding handler after the router has started

You can add a new handler while the router is already running.
To do that, you need to call `AddConsumerHandler`, `AddHandler` or `AddSubscription` and call `RunHandlers`.

{{% load-snippet-partial file="src-link/message/router.go" first_line_contains="// RunHandlers" last_line_contains="func (r *Router) RunHandlers" padding_after="0" %}}

## Stopping running handler

It is possible to stop **just one running handler** by calling `Stop()`.

`Stopped()` is closed after the handler has finished processing the messages it received.
If you call `Stop()` from the handler's own function, don't wait for `Stopped()` there, as it would block forever.

Please keep in mind, that router will be closed when there are no running handlers.

{{% load-snippet-partial file="src-link/message/router.go" first_line_contains="// Stop" last_line_contains="func (h *Handler) Stop()" padding_after="0" %}}

## Switching the handler of a subscription

You can change how a subscription processes messages without stopping it.

First, add handlers to the router's catalog with `RegisterHandler` or `RegisterConsumerHandler`. It doesn't subscribe to any topic.
Next, add a subscription that uses one of them with `AddSubscription`, and call `SetSubscriptionHandler` to switch to another one:

{{% load-snippet-partial file="src-link/message/router.go" first_line_contains="// SetSubscriptionHandler" last_line_contains="func (r *Router) SetSubscriptionHandler" padding_after="0" %}}

Handlers added with `AddHandler` and `AddConsumerHandler` are in the catalog until their subscription stops.
Their name is also the ID of the subscription, so you can switch them in the same way.

Handlers added with `RegisterHandler` and `AddHandler` can be used only by subscriptions with a publisher.

To switch several subscriptions together, use `SetSubscriptionsHandler`: it switches all of them or none.

A handler that no subscription uses can be removed from the catalog with `UnregisterHandler`.

## Execution models

*Subscribers* can consume either one message at a time or multiple messages in parallel.

* **Single stream of messages** is the simplest approach and it means that until a `msg.Ack()` is called, the subscriber
  will not receive any new messages.
* **Multiple message streams** are supported only by some subscribers. By subscribing to multiple topic partitions at once,
  several messages can be consumed in parallel, even previous messages that were not acked (for example, the Kafka subscriber
  works like this). Router handles this model by running concurrent `HandlerFunc`s, one for each partition.
  
See the chosen Pub/Sub documentation for supported execution models.

## Middleware

{{% load-snippet-partial file="src-link/message/router.go" first_line_contains="// HandlerMiddleware" last_line_contains="type HandlerMiddleware" padding_after="1" %}}

A full list of standard middleware can be found in [Middleware]({{< ref "/docs/middlewares" >}}).

## Plugin

{{% load-snippet-partial file="src-link/message/router.go" first_line_contains="// RouterPlugin" last_line_contains="type RouterPlugin" padding_after="1" %}}

A full list of standard plugins can be found in [message/router/plugin](https://github.com/ThreeDotsLabs/watermill/tree/master/message/router/plugin).

## Context

Each message received by handler holds some useful values in the `context`:

{{% load-snippet-partial file="src-link/message/router_context.go" first_line_contains="// HandlerNameFromCtx" last_line_contains="func PublishTopicFromCtx" padding_after="2" %}}
