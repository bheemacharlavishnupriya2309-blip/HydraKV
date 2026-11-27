package main

import (
	"bufio"
	"fmt"
	"os"
	"strings"

	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/storage"
)

func main() {
	// Initialize LSM storage.
	store, err := storage.NewLSMStore()
	if err != nil {
		fmt.Println("Error starting HydraKV:", err)
		return
	}
	defer store.Close()

	fmt.Println("Welcome to HydraKV")
	fmt.Println("Commands: PUT, GET, DELETE, COMPACT, EXIT")

	scanner := bufio.NewScanner(os.Stdin)

	for {
		fmt.Print("HydraKV> ")

		if !scanner.Scan() {
			break
		}

		input := strings.TrimSpace(scanner.Text())

		if input == "" {
			continue
		}

		parts := strings.SplitN(input, " ", 3)

		switch strings.ToUpper(parts[0]) {

		case "PUT":
			if len(parts) < 3 {
				fmt.Println("Usage: PUT key value")
				continue
			}

			err := store.Put(parts[1], parts[2])

			if err != nil {
				fmt.Println("Error:", err)
			} else {
				fmt.Println("Key inserted successfully")
			}

		case "GET":
			if len(parts) < 2 {
				fmt.Println("Usage: GET key")
				continue
			}

			value, ok := store.Get(parts[1])

			if ok {
				fmt.Println("Value:", value)
			} else {
				fmt.Println("Key not found")
			}

		case "DELETE":
			if len(parts) < 2 {
				fmt.Println("Usage: DELETE key")
				continue
			}

			err := store.Delete(parts[1])

			if err != nil {
				fmt.Println("Error:", err)
			} else {
				fmt.Println("Key deleted successfully")
			}

		case "COMPACT":
			err := store.Compact()

			if err != nil {
				fmt.Println("Compaction error:", err)
			} else {
				fmt.Println("Compaction completed successfully")
			}

		case "EXIT":
			fmt.Println("Shutting down HydraKV")
			return

		default:
			fmt.Println("Invalid command")
		}
	}
}
