package ha

import (
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/logs"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/stream"
)

const (
	StatusOpen               = 1
	StatusClosed             = 2
	StatusStreamDoesNotExist = 3
	StatusReconnecting       = 4
)

// BackOffConfiguration defines the configuration for the backoff strategy used during retries.
// It includes the minimum and maximum intervals for the backoff,
// as well as a flag to enable or disable randomization of the wait time.
// Note: The intervals are specified in seconds and low values can lead to a high number of retries in a short period,
// potentially overwhelming the system.
type BackOffConfiguration struct {
	// MinInterval is the minimum interval (in seconds) to wait before retrying.
	// It must be at least 1 second.
	MinInterval int

	// MaxInterval is the maximum interval (in seconds) to wait before retrying.
	// It must not exceed 100 seconds and should be greater than or equal to MinInterval.
	MaxInterval int

	// EnableRandom determines whether to add a random jitter to the wait time.
	// If true, a random value between MinInterval and MaxInterval will be added to the wait time.
	// By default, it is true, which helps to avoid thundering herd problems during retries.
	// see NewBackOffConfiguration() for default values.
	EnableRandom bool
}

func NewBackOffConfiguration() *BackOffConfiguration {
	return &BackOffConfiguration{
		MinInterval:  3,
		MaxInterval:  8,
		EnableRandom: true,
	}
}

// Validate checks the BackOffConfiguration values.
// MinInterval can't be less than 1 and MaxInterval can't be more than 100 (seconds).
func (b *BackOffConfiguration) Validate() error {
	if b == nil {
		return fmt.Errorf("the back off configuration is mandatory")
	}
	if b.MinInterval < 1 {
		return fmt.Errorf("invalid back off configuration: MinInterval can't be less than 1, got %d", b.MinInterval)
	}
	if b.MaxInterval > 100 {
		return fmt.Errorf("invalid back off configuration: MaxInterval can't be more than 100, got %d", b.MaxInterval)
	}
	if b.MaxInterval < b.MinInterval {
		return fmt.Errorf("invalid back off configuration: MaxInterval (%d) can't be less than MinInterval (%d)", b.MaxInterval, b.MinInterval)
	}
	return nil
}

type newEntityInstance func() error

type IReliable interface {
	setStatus(value int)
	getInfo() string
	getEnv() *stream.Environment
	getNewInstance(streamName string) newEntityInstance
	getTimeOut() time.Duration
	getBackOffConfiguration() *BackOffConfiguration
	GetStatus() int
	GetStreamName() string
	GetStatusAsString() string
}

// Retry is a function that retries the IReliable to the stream
// The first step is to set the status to reconnecting
// Then it sleeps for a random time between 2 and the timeout to avoid overlapping with other reconnecting
// Then it checks if the stream exists. During the restart the stream could be deleted
// If the stream does not exist it returns a StreamDoesNotExist error
// If the stream exists it tries to create a new instance of the IReliable

//
// The stream could be in a `StreamNotAvailable` status or the `LeaderNotReady`
// `StreamNotAvailable`  is a server side error: Stream exists but is not available for the producer and consumer
// `LeaderNotReady` is a client side error: Stream exists it is Ready but the leader is not elected yet. It is mandatory for the Producer
// In both cases it retries the reconnection

func retry(backoff int, reliable IReliable, streamName string) (error, bool) {
	waitTime := randomWaitWithBackoff(backoff, reliable.getBackOffConfiguration())
	logs.LogInfo("[Reliable] - The %s for the stream %s is in reconnection in %d milliseconds", reliable.getInfo(), streamName, waitTime)

	// Super stream consumers expose a terminal signal so Close can interrupt
	// backoff and drain pending partition notifications without reopening them.
	var stopped <-chan struct{}
	if closer, ok := reliable.(interface{ retryStop() <-chan struct{} }); ok {
		stopped = closer.retryStop()
	}
	timer := time.NewTimer(time.Duration(waitTime) * time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-stopped:
		return stream.AlreadyClosed, false
	}
	streamMetaData, errS := reliable.getEnv().StreamMetaData(streamName)
	select {
	case <-stopped:
		return stream.AlreadyClosed, false
	default:
	}
	if errors.Is(errS, stream.StreamDoesNotExist) {
		logs.LogInfo("[Reliable] - The stream %s does not exist for %s. Stopping it", streamName, reliable.getInfo())
		return errS, false
	}
	if errors.Is(errS, stream.StreamNotAvailable) {
		logs.LogInfo("[Reliable] - The stream %s is not available for %s. Trying to reconnect", streamName, reliable.getInfo())
		return retry(backoff+1, reliable, streamName)
	}
	if errors.Is(errS, stream.LeaderNotReady) {
		logs.LogInfo("[Reliable] - The leader for the stream %s is not ready for %s. Trying to reconnect", streamName, reliable.getInfo())
		return retry(backoff+1, reliable, streamName)
	}

	if errors.Is(errS, stream.StreamMetadataFailure) {
		logs.LogInfo("[Reliable] - Fail to retrieve the %s metadata for %s. Trying to reconnect", streamName, reliable.getInfo())
		return retry(backoff+1, reliable, streamName)
	}

	var result error
	if streamMetaData != nil {
		logs.LogInfo("[Reliable] - The stream %s exists. Reconnecting the %s.", streamName, reliable.getInfo())
		result = reliable.getNewInstance(streamName)()
		if errors.Is(result, stream.AlreadyClosed) {
			return result, false
		}
		if result == nil {
			logs.LogInfo("[Reliable] - The stream %s exists. %s reconnected.", streamName, reliable.getInfo())
		} else {
			logs.LogInfo("[Reliable] - error %s creating %s for the stream %s. Trying to reconnect", result, reliable.getInfo(), streamName)
			return retry(backoff+1, reliable, streamName)
		}
	} else {
		logs.LogError("[Reliable] - The stream %s does not exist for %s. Closing..", streamName, reliable.getInfo())
		return stream.StreamDoesNotExist, false
	}

	return result, true
}

func randomWaitWithBackoff(attempt int, cfg *BackOffConfiguration) int {
	if cfg == nil {
		cfg = NewBackOffConfiguration()
	}
	baseWait := cfg.MinInterval * 1_000
	if cfg.EnableRandom {
		r := rand.New(rand.NewSource(time.Now().UnixNano()))
		baseWait += r.Intn(cfg.MaxInterval * 1_000)
	}

	// Double the wait for each attempt, stopping once it reaches MaxInterval.
	// Shifting by attempt-1 directly overflows int after a few dozen attempts
	// and returns a zero or negative wait.
	maxWait := cfg.MaxInterval * 1_000
	waitTime := baseWait
	for i := 1; i < attempt && waitTime < maxWait; i++ {
		// Doubling from above maxWait/2 would pass maxWait, and could
		// overflow int when MaxInterval is very large.
		if waitTime > maxWait/2 {
			return maxWait
		}
		waitTime *= 2
	}

	return min(waitTime, maxWait)
}
func getStatusAsString(c IReliable) string {
	switch c.GetStatus() {
	case StatusOpen:
		return "Open"
	case StatusClosed:
		return "Closed"
	case StatusStreamDoesNotExist:
		return "StreamDoesNotExist"
	case StatusReconnecting:
		return "Reconnecting"
	default:
		return "Unknown"
	}
}

/// ***** Publishers ***** ///

func isReadyToSend(p IReliable, reconnectionSignal *sync.Cond) error {
	if p.GetStatus() == StatusStreamDoesNotExist {
		return stream.StreamDoesNotExist
	}

	if p.GetStatus() == StatusClosed {
		return fmt.Errorf("%s is closed", p.getInfo())
	}

	if p.GetStatus() == StatusReconnecting {
		logs.LogDebug("[Reliable] %s is reconnecting. The send is blocked", p.getInfo())
		reconnectionSignal.L.Lock()
		reconnectionSignal.Wait()
		reconnectionSignal.L.Unlock()
		logs.LogDebug("[Reliable] %s reconnected. The send is unlocked", p.getInfo())
	}

	return nil
}

func checkWriteError(p IReliable, errW error) error {
	if errW != nil {
		switch {
		case errors.Is(errW, stream.FrameTooLarge):
			{
				return stream.FrameTooLarge
			}
		default:
			time.Sleep(500 * time.Millisecond)
			logs.LogError("[Reliable] %s - error during send %s", p.getInfo(), errW.Error())
		}
	}
	return nil
}
