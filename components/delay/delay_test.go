package delay_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ThreeDotsLabs/watermill/components/delay"
	"github.com/ThreeDotsLabs/watermill/message"
)

func TestMessage_delayed_until_keeps_fraction_of_second(t *testing.T) {
	expected := time.Date(2026, time.January, 2, 3, 4, 5, 900_000_000, time.UTC)

	msg := message.NewMessage("1", nil)
	delay.Message(msg, delay.Until(expected))

	// Pub/Subs parse the metadata with time.RFC3339, which accepts fractional seconds.
	delayedUntil, err := time.Parse(time.RFC3339, msg.Metadata.Get(delay.DelayedUntilKey))
	require.NoError(t, err)

	assert.True(t, expected.Equal(delayedUntil), "expected %s, got %s", expected, delayedUntil)
}

func TestMessage_delay_shorter_than_second(t *testing.T) {
	delayedFor := 500 * time.Millisecond

	msg := message.NewMessage("1", nil)
	before := time.Now()
	delay.Message(msg, delay.For(delayedFor))

	delayedUntil, err := time.Parse(time.RFC3339, msg.Metadata.Get(delay.DelayedUntilKey))
	require.NoError(t, err)

	assert.False(t, delayedUntil.Before(before.Add(delayedFor)), "message would be delivered before the delay passes")
}
