package auth

import (
	"sync"
	"testing"
)

func TestConcurrentJWTInitialization(t *testing.T) {
	t.Setenv("JWT_SECRET", "")
	const callers = 32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for id := range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			token, err := GenerateToken(uint(id+1), "gofeed")
			if err != nil {
				t.Errorf("sign token: %v", err)
				return
			}
			claims, err := ParseToken(token)
			if err != nil {
				t.Errorf("parse token: %v", err)
				return
			}
			if claims.AccountID != uint(id+1) {
				t.Errorf("account ID = %d, want %d", claims.AccountID, id+1)
			}
		}()
	}
	close(start)
	wg.Wait()
}
