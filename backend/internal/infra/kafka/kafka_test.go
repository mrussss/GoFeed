package kafka

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestPublishHonorsCallerDeadlineWhenBrokerDoesNotReply(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	p, err := NewProducer([]string{listener.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := p.Publish(ctx, LikeCommands, 1, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("publish returned %v, want DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("publish took %s with a 30 ms deadline", elapsed)
	}
}
