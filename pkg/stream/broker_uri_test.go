package stream

import (
	"net/url"
	"testing"
)

func TestBrokerGetUriEscapesCredentials(t *testing.T) {
	for _, secret := range []string{"guest", "", "p@ss", "p:ss", "p#ss", "p/ss", "p?ss", "p%ss", "p%41", "p ss"} {
		broker := &Broker{Scheme: "rabbitmq-stream", User: secret + "user", Password: secret,
			Host: "localhost", Port: "5552", Vhost: "/"}

		parsed, err := url.Parse(broker.GetUri())
		if err != nil {
			t.Errorf("password %q: %v", secret, err)
			continue
		}
		password, _ := parsed.User.Password()
		if parsed.User.Username() != secret+"user" || password != secret || parsed.Host != "localhost:5552" {
			t.Errorf("password %q: got user %q, password %q, host %q",
				secret, parsed.User.Username(), password, parsed.Host)
		}
	}
}
