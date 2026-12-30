package stream

import (
	"strconv"
	"sync"
	"testing"

	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/amqp"
	"github.com/rabbitmq/rabbitmq-stream-go-client/pkg/message"
)

func TestKeyRoutingStrategyConcurrentRoute(t *testing.T) {
	strategy := NewKeyRoutingStrategy(func(msg message.StreamMessage) string {
		return msg.GetApplicationProperties()["key"].(string)
	})
	strategy.SetRouteParameters("invoices", func(_ string, _ string) ([]string, error) {
		return []string{"invoices-0"}, nil
	})

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for i := range 500 {
				msg := amqp.NewMessage(nil)
				msg.ApplicationProperties = map[string]any{"key": strconv.Itoa(i)}
				route, err := strategy.Route(msg, []string{"invoices-0"})
				if err != nil || len(route) != 1 {
					t.Errorf("route %v, error %v", route, err)
					return
				}
			}
		})
	}
	wg.Wait()
}
