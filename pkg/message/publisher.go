package message

import (
	"github.com/nats-io/nats.go"
)

type Publisher interface {
	Publish(string, []byte) error
}

func NewPublisher(nc *nats.Conn) Publisher {
	return &natsPublisher{
		nc: nc,
	}
}

type natsPublisher struct {
	nc *nats.Conn
}

func (p *natsPublisher) Publish(subj string, data []byte) error {
	return p.nc.Publish(subj, data)
}
