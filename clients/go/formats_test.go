package wsclient_test

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	wsclient "mircoServer/pkg/ws/clients/go"
	wsserver "mircoServer/pkg/ws/server"

	"google.golang.org/protobuf/types/known/wrapperspb"
)

func startFormatServer(t *testing.T) (*wsserver.Server, string) {
	t.Helper()
	cfg := testServerConfig()
	srv := wsserver.New(wsserver.WithConfig(cfg))
	if err := srv.ConfigError(); err != nil {
		t.Fatal(err)
	}
	err := srv.Register(
		wsserver.Route{
			ID:     1001,
			NewReq: func() any { return &testReq{} },
			Handler: func(ctx context.Context, s *wsserver.Session, req any) (any, error) {
				return &testResp{Greeting: "hello " + req.(*testReq).Name}, nil
			},
		},
		wsserver.Route{
			ID:     1002,
			NewReq: func() any { return &wrapperspb.StringValue{} },
			Handler: func(ctx context.Context, s *wsserver.Session, req any) (any, error) {
				return wrapperspb.String("hello " + req.(*wrapperspb.StringValue).GetValue()), nil
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		srv.Close()
	})
	return srv, "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"
}

func TestClientWireFormatMatrix(t *testing.T) {
	_, addr := startFormatServer(t)

	wires := []string{"binary", "json"}
	formats := []string{"json", "protobuf", "bson"}

	for _, wire := range wires {
		for _, format := range formats {
			t.Run(wire+"_"+format, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				c, err := dialWithOpts(ctx, wsclient.Options{
					URL:       addr,
					Wire:      wire,
					Format:    format,
					Heartbeat: time.Second,
				})
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()

				if format == "protobuf" {
					resp, err := c.Request(ctx, 1002, wrapperspb.String("proto"), 3*time.Second)
					if err != nil {
						t.Fatal(err)
					}
					var out wrapperspb.StringValue
					if err := resp.Decode(c.Format(), &out); err != nil {
						t.Fatal(err)
					}
					if out.GetValue() != "hello proto" {
						t.Fatalf("value = %q", out.GetValue())
					}
					return
				}

				resp, err := c.Request(ctx, 1001, &testReq{Name: format}, 3*time.Second)
				if err != nil {
					t.Fatal(err)
				}
				var out testResp
				if err := resp.Decode(c.Format(), &out); err != nil {
					t.Fatal(err)
				}
				if out.Greeting != "hello "+format {
					t.Fatalf("greeting = %q", out.Greeting)
				}
			})
		}
	}
}
