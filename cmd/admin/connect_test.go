package main

import (
	"bytes"
	"context"
	"net"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
)

type largeDeadLetter struct {
	types.UnimplementedAdminServiceServer
	payload []byte
}

func (s largeDeadLetter) GetDeadLetter(context.Context, *types.GetDeadLetterRequest) (*types.GetDeadLetterResponse, error) {
	return &types.GetDeadLetterResponse{Payload: s.payload}, nil
}

// A node accepts payloads of up to 4 MiB. With what goes with it, such a dead
// letter was more than the connection took, and "show" could not show it.
func TestConnectTakesTheLargestDeadLetter(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("x"), 4<<20)
	server := grpc.NewServer()
	types.RegisterAdminServiceServer(server, largeDeadLetter{payload: payload})
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()

	conn, err := connect(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	resp, err := types.NewAdminServiceClient(conn).GetDeadLetter(context.Background(), &types.GetDeadLetterRequest{Id: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(resp.GetPayload(), payload) {
		t.Fatalf("%d bytes of payload, want %d", len(resp.GetPayload()), len(payload))
	}
}
