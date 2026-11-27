package main

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	conn, err := grpc.NewClient(
		"localhost:50053",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		fmt.Println("Connection error:", err)
		return
	}
	defer conn.Close()

	client := api.NewHydraKVClient(conn)

	fmt.Println("Connected to HydraKV server")
	fmt.Println("Commands: PUT, GET, DELETE, EXIT")

	scanner := bufio.NewScanner(os.Stdin)

	for {
		fmt.Print("HydraKV Client> ")

		if !scanner.Scan() {
			break
		}

		input := strings.TrimSpace(scanner.Text())
		if input == "" {
			continue
		}

		parts := strings.SplitN(input, " ", 3)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)

		switch strings.ToUpper(parts[0]) {
		case "PUT":
			if len(parts) < 3 {
				fmt.Println("Usage: PUT key value")
				cancel()
				continue
			}

			response, err := client.Put(ctx, &api.PutRequest{
				Key:   parts[1],
				Value: parts[2],
			})

			if err != nil {
				fmt.Println("Error:", err)
			} else {
				fmt.Println(response.GetMessage())
			}

		case "GET":
			if len(parts) < 2 {
				fmt.Println("Usage: GET key")
				cancel()
				continue
			}

			response, err := client.Get(ctx, &api.GetRequest{
				Key: parts[1],
			})

			if err != nil {
				fmt.Println("Error:", err)
			} else {
				fmt.Println("Value:", response.GetValue())
			}

		case "DELETE":
			if len(parts) < 2 {
				fmt.Println("Usage: DELETE key")
				cancel()
				continue
			}

			response, err := client.Delete(ctx, &api.DeleteRequest{
				Key: parts[1],
			})

			if err != nil {
				fmt.Println("Error:", err)
			} else {
				fmt.Println(response.GetMessage())
			}

		case "EXIT":
			cancel()
			fmt.Println("Client disconnected")
			return

		default:
			fmt.Println("Invalid command")
		}

		cancel()
	}
}
