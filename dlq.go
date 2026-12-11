package kafka

import (
	"errors"
	"fmt"
	"maps"
	"strconv"
	"time"
	"unicode/utf8"
)

// The headers added to the messages sent to the dead letter queue, describing
// where the message came from and why it failed. They are the headers of the
// PHP package, so dead letters of Go and PHP consumers can be read the same
// way. Values are strings, and timestamps are in milliseconds since the Unix
// epoch, like Kafka timestamps.
const (
	// DLQHeaderOriginalTopic is the topic the message was consumed from.
	DLQHeaderOriginalTopic = "laravel-kafka::original-topic"
	// DLQHeaderOriginalPartition is the partition the message was consumed
	// from.
	DLQHeaderOriginalPartition = "laravel-kafka::original-partition"
	// DLQHeaderOriginalOffset is the offset of the message in its original
	// partition.
	DLQHeaderOriginalOffset = "laravel-kafka::original-offset"
	// DLQHeaderOriginalTimestamp is the Kafka timestamp of the original
	// message, when it has one.
	DLQHeaderOriginalTimestamp = "laravel-kafka::original-timestamp"
	// DLQHeaderConsumerGroup is the group of the consumer that failed to
	// handle the message, when it has one.
	DLQHeaderConsumerGroup = "laravel-kafka::consumer-group"
	// DLQHeaderAttempts is how many times the handler received the message,
	// counting the first one.
	DLQHeaderAttempts = "laravel-kafka::attempts"
	// DLQHeaderFailedAt is when the message was sent to the dead letter queue.
	DLQHeaderFailedAt = "laravel-kafka::failed-at"
	// DLQHeaderErrorType is the type of the error, such as
	// *orders.ProcessingError. It is the error a handler wrapped, through
	// every layer.
	DLQHeaderErrorType = "laravel-kafka::exception-class"
	// DLQHeaderErrorMessage is the message of the error, cut to its first
	// 4 KB.
	DLQHeaderErrorMessage = "laravel-kafka::exception-message"
	// DLQHeaderErrorCode is the librdkafka error code of the error, or 0 for
	// other errors.
	DLQHeaderErrorCode = "laravel-kafka::exception-code"
)

// maxDLQErrorMessageBytes limits the error message of a dead letter. Error
// messages can be large, such as database errors holding a whole query, and
// a dead letter larger than message.max.bytes is rejected, which would stop
// the consumer every time it reads the message.
const maxDLQErrorMessageBytes = 4096

// dlqHeaders returns the headers of a dead letter: the headers of the
// original message, then the headers of a [DLQHeaders] error, then the
// headers describing the failure, which nothing else can overwrite.
func dlqHeaders(message *ConsumerMessage, headers map[string]string, failure error, group string, failedAt time.Time) map[string]string {
	result := maps.Clone(headers)
	if result == nil {
		result = map[string]string{}
	}

	var extra DLQHeaders
	if errors.As(failure, &extra) {
		for name, value := range extra.DLQHeaders() {
			if name != "" {
				result[name] = value
			}
		}
	}

	result[DLQHeaderOriginalTopic] = message.Topic
	result[DLQHeaderOriginalPartition] = strconv.FormatInt(int64(message.Partition), 10)
	result[DLQHeaderOriginalOffset] = strconv.FormatInt(message.Offset, 10)
	// librdkafka reports -1 for messages without a timestamp, and messages
	// given to the fake have the zero time.
	if !message.Timestamp.IsZero() && message.Timestamp.UnixMilli() >= 0 {
		result[DLQHeaderOriginalTimestamp] = strconv.FormatInt(message.Timestamp.UnixMilli(), 10)
	} else {
		delete(result, DLQHeaderOriginalTimestamp)
	}
	if group != "" {
		result[DLQHeaderConsumerGroup] = group
	} else {
		delete(result, DLQHeaderConsumerGroup)
	}
	result[DLQHeaderAttempts] = strconv.Itoa(max(message.Attempts, 1))
	result[DLQHeaderFailedAt] = strconv.FormatInt(failedAt.UnixMilli(), 10)
	result[DLQHeaderErrorType] = fmt.Sprintf("%T", rootCause(failure))
	result[DLQHeaderErrorMessage] = truncateUTF8(failure.Error(), maxDLQErrorMessageBytes)
	result[DLQHeaderErrorCode] = strconv.Itoa(int(errorCode(failure)))

	return result
}

// truncateUTF8 cuts s to at most limit bytes, without splitting a character.
func truncateUTF8(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}

	return s[:cut]
}
