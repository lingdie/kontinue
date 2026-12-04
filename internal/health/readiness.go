// Package health provides the common readiness response for the HTTP services.
package health

import (
	"context"
	"net/http"
	"time"
)

// Readiness sets one shared deadline for the dependencies required to serve
// traffic. Connection strings and backend errors stay out of the HTTP response.
func Readiness(checks ...func(context.Context) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		w.Header().Set("Cache-Control", "no-store")
		for _, check := range checks {
			if err := check(ctx); err != nil {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
		}
		_, _ = w.Write([]byte("ok"))
	}
}
