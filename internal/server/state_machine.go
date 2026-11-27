package server

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/raft"
	"github.com/bheemacharlavishnupriya2309-blip/HydraKV/internal/storage"
)

type raftCommand struct {
	Operation string `json:"operation"`
	Key       string `json:"key"`
	Value     string `json:"value,omitempty"`
}

// ApplyRaftEntry executes a committed Raft log entry
// against the local LSM storage engine.
func ApplyRaftEntry(
	store *storage.LSMStore,
	entry raft.LogEntry,
) error {
	var command raftCommand

	// First try the JSON command format.
	err := json.Unmarshal([]byte(entry.Command), &command)

	// Support older commands such as:
	// PUT name Vishnu
	// DELETE name
	if err != nil {
		parts := strings.SplitN(entry.Command, " ", 3)

		if len(parts) < 2 {
			return fmt.Errorf("invalid Raft command: %s", entry.Command)
		}

		command.Operation = strings.ToUpper(parts[0])
		command.Key = parts[1]

		if command.Operation == "PUT" {
			if len(parts) != 3 {
				return fmt.Errorf("PUT command requires a value")
			}
			command.Value = parts[2]
		}
	}

	command.Operation = strings.ToUpper(command.Operation)

	if command.Key == "" {
		return fmt.Errorf("Raft command key cannot be empty")
	}

	switch command.Operation {
	case "PUT":
		return store.Put(command.Key, command.Value)

	case "DELETE":
		return store.ApplyDelete(command.Key)

	default:
		return fmt.Errorf(
			"unsupported Raft operation: %s",
			command.Operation,
		)
	}
}
