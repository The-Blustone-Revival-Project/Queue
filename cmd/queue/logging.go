package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"
)

// stdout is authoritative. A slow or unavailable optional Loki must never block dispatch.
type mirror chan []byte

func (m mirror) Write(b []byte) (int, error) {
	n, e := os.Stdout.Write(b)
	select {
	case m <- bytes.Clone(b):
	default:
	}
	return n, e
}
func logging() {
	endpoint := os.Getenv("QUEUE_LOKI_URL")
	if endpoint == "" {
		slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
		return
	}
	lines := make(mirror, 256)
	slog.SetDefault(slog.New(slog.NewJSONHandler(lines, nil)))
	go func() {
		client := &http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		for line := range lines {
			values := [][]string{{strconv.FormatInt(time.Now().UnixNano(), 10), string(line)}}
			for len(lines) > 0 && len(values) < 64 {
				values = append(values, []string{strconv.FormatInt(time.Now().UnixNano(), 10), string(<-lines)})
			}
			body, _ := json.Marshal(map[string]any{"streams": []any{map[string]any{"stream": map[string]string{"service_name": "queue"}, "values": values}}})
			resp, e := client.Post(endpoint, "application/json", bytes.NewReader(body))
			if e == nil {
				resp.Body.Close()
			}
		}
	}()
}
