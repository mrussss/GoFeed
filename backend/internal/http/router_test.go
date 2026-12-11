package http

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/mrussss/GoFeed/backend/internal/auth"
	"github.com/mrussss/GoFeed/backend/internal/config"
	rediscache "github.com/mrussss/GoFeed/backend/internal/infra/redis"
	"github.com/mrussss/GoFeed/backend/internal/notification"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestNotificationStreamChecksCachedSession(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	lab := miniredis.RunT(t)
	cache := rediscache.NewClient(redis.NewClient(&redis.Options{Addr: lab.Addr()}), "test:")
	t.Cleanup(func() { _ = cache.Close() })
	server := httptest.NewServer(NewRouter(nil, cache, nil, notification.NewSSEHub(nil), config.DefaultFollowingFeedConfig()))
	t.Cleanup(server.Close)

	token, err := auth.GenerateToken(1, "stream")
	if err != nil {
		t.Fatal(err)
	}
	key := cache.Key("account:%d", 1)
	if err := cache.SetBytes(ctx, key, []byte(token), time.Minute); err != nil {
		t.Fatal(err)
	}
	getStream := func() *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/notification/stream?token="+token, nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = res.Body.Close() })
		return res
	}
	res := getStream()
	if res.StatusCode != http.StatusOK || res.Header.Get("X-Accel-Buffering") != "no" {
		t.Fatalf("expected stream response, got %d", res.StatusCode)
	}
	if line, err := bufio.NewReader(res.Body).ReadString('\n'); err != nil || line != ": connected\n" {
		t.Fatalf("expected initial SSE comment, got %q, %v", line, err)
	}
	if err := res.Body.Close(); err != nil {
		t.Fatal(err)
	}

	if err := cache.SetBytes(ctx, key, []byte("replacement"), time.Minute); err != nil {
		t.Fatal(err)
	}
	if status := getStream().StatusCode; status != http.StatusUnauthorized {
		t.Fatalf("revoked token status = %d, want %d", status, http.StatusUnauthorized)
	}
}
