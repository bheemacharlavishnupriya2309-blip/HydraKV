package tests

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/api"
	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/server"
	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/storage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestGRPCOperations(t *testing.T) {
	dir := t.TempDir()

	store, err := storage.NewLSMStoreWithDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	grpcServer := grpc.NewServer()
	api.RegisterHydraKVServer(grpcServer, server.NewGRPCServer(store))

	go grpcServer.Serve(listener)
	defer grpcServer.Stop()

	conn, err := grpc.NewClient(
		listener.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	client := api.NewHydraKVClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err = client.Put(ctx, &api.PutRequest{
		Key:   "name",
		Value: "Vishnu",
	})
	if err != nil {
		t.Fatal("PUT failed:", err)
	}

	response, err := client.Get(ctx, &api.GetRequest{
		Key: "name",
	})
	if err != nil {
		t.Fatal("GET failed:", err)
	}

	if response.GetValue() != "Vishnu" {
		t.Fatalf("Expected Vishnu, got %s", response.GetValue())
	}

	_, err = client.Delete(ctx, &api.DeleteRequest{
		Key: "name",
	})
	if err != nil {
		t.Fatal("DELETE failed:", err)
	}

	_, err = client.Get(ctx, &api.GetRequest{
		Key: "name",
	})
	if err == nil {
		t.Fatal("Expected NotFound error after deletion")
	}
}
