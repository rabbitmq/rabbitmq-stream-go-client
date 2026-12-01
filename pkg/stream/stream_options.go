package stream

import (
	"fmt"
	"time"
)

// MaxStreamInitialOffset is the largest initial offset the broker accepts for a stream.
const MaxStreamInitialOffset = int64(1)<<62 - 1

type StreamOptions struct {
	MaxAge              time.Duration
	MaxLengthBytes      *ByteCapacity
	MaxSegmentSizeBytes *ByteCapacity
	InitialOffset       int64
}

func (s *StreamOptions) SetMaxAge(maxAge time.Duration) *StreamOptions {
	s.MaxAge = maxAge
	return s
}

func (s *StreamOptions) SetMaxLengthBytes(maxLength *ByteCapacity) *StreamOptions {
	s.MaxLengthBytes = maxLength
	return s
}

func (s *StreamOptions) SetMaxSegmentSizeBytes(segmentSize *ByteCapacity) *StreamOptions {
	s.MaxSegmentSizeBytes = segmentSize
	return s
}

// SetInitialOffset sets the offset of the first message published to the stream.
// The stream starts at offset 0 when it is not set.
// Requires RabbitMQ 4.4.0 or more.
func (s *StreamOptions) SetInitialOffset(initialOffset int64) *StreamOptions {
	s.InitialOffset = initialOffset
	return s
}

func (s StreamOptions) buildParameters() (map[string]string, error) {
	res := map[string]string{"queue-leader-locator": "least-leaders"}

	if s.MaxLengthBytes != nil {
		if s.MaxLengthBytes.error != nil {
			return nil, s.MaxLengthBytes.error
		}

		if s.MaxLengthBytes.bytes > 0 {
			res["max-length-bytes"] = fmt.Sprintf("%d", s.MaxLengthBytes.bytes)
		}
	}

	if s.MaxSegmentSizeBytes != nil {
		if s.MaxSegmentSizeBytes.error != nil {
			return nil, s.MaxSegmentSizeBytes.error
		}

		if s.MaxSegmentSizeBytes.bytes > 0 {
			res["stream-max-segment-size-bytes"] = fmt.Sprintf("%d", s.MaxSegmentSizeBytes.bytes)
		}
	}

	if s.MaxAge > 0 {
		res["max-age"] = fmt.Sprintf("%.0fs", s.MaxAge.Seconds())
	}

	if s.InitialOffset < 0 || s.InitialOffset > MaxStreamInitialOffset {
		return nil, fmt.Errorf("initial offset must be between 0 and %d, given: %d",
			MaxStreamInitialOffset, s.InitialOffset)
	}

	if s.InitialOffset > 0 {
		res["stream-initial-offset"] = fmt.Sprintf("%d", s.InitialOffset)
	}
	return res, nil
}

func NewStreamOptions() *StreamOptions {
	return &StreamOptions{}
}
