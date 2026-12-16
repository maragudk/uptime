package http

import (
	"errors"
	"log/slog"
	"net/http"

	"app/model"
)

// Inbound handles calls to inbound checks, as POST requests to /inbound/{id}.
func Inbound(mux *http.ServeMux, log *slog.Logger, m monitor) {
	mux.HandleFunc("POST /inbound/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := model.ID(r.PathValue("id"))

		if err := m.ReceiveInbound(r.Context(), id); err != nil {
			if errors.Is(err, model.ErrCheckNotFound) {
				http.Error(w, "Not Found", http.StatusNotFound)
				return
			}
			log.Error("Error receiving inbound call", "error", err)
			http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
			return
		}

		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte("OK\n"))
	})
}
