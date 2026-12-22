package route

import (
	"context"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/metacubex/http"
	"github.com/metacubex/http/httptest"
)

func TestSilentLogsCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodGet, "/logs?level=silent", nil).WithContext(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		getLogs(httptest.NewRecorder(), req)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("cancelled request waited for another log message")
	}
}

func TestSilentLogsWebSocketDisconnect(t *testing.T) {
	for _, mode := range []string{"eof", "close-frame"} {
		t.Run(mode, func(t *testing.T) {
			done := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(done)
				getLogs(w, r)
			}))
			defer srv.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			conn, _, _, err := ws.Dial(ctx, "ws://"+srv.Listener.Addr().String()+"/logs?level=silent")
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if mode == "eof" {
				conn.Close()
			} else {
				conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
				if err = ws.WriteFrame(conn, ws.MaskFrame(ws.NewCloseFrame(nil))); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal("disconnected WebSocket retained log handler")
			}
		})
	}
}
