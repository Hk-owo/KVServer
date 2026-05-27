package server

import (
	"bufio"
	"errors"
	"net"

	"KVServer/internal/protocol"
	"KVServer/internal/storage"
)

type Handler struct {
	storage *storage.MemoryStorage
}

func NewHandler(storage *storage.MemoryStorage) *Handler {
	return &Handler{storage: storage}
}

func (handler *Handler) Handle(conn net.Conn) {
	defer conn.Close()
	scanner := bufio.NewScanner(conn)

	for scanner.Scan() {
		line := scanner.Text()
		req, err := protocol.ParseCommand(line)
		if err != nil {
			conn.Write([]byte("ERR invalid command"))
			continue
		}
		resp := handler.Dispatch(req)
		conn.Write([]byte(protocol.FormatResponse(resp)))
	}
}

func (handler *Handler) Dispatch(req *protocol.Command) *protocol.Response {
	switch req.Cmd {
	case protocol.CmdGet:
		val, err := handler.storage.Get(req.Key)
		if err != nil {
			if errors.Is(err, storage.ErrKeyNotFound) {
				return &protocol.Response{OK: false, Err: "Key not found"}
			}
			return &protocol.Response{OK: false, Err: err.Error()}
		}
		return &protocol.Response{OK: true, Value: val}
	case protocol.CmdSet:
		err := handler.storage.Set(req.Key, req.Value)
		if err != nil {
			return &protocol.Response{OK: false, Err: err.Error()}
		}
		return &protocol.Response{OK: true}
	case protocol.CmdDel:
		err := handler.storage.Delete(req.Key)
		if err != nil {
			return &protocol.Response{OK: false, Err: err.Error()}
		}
		return &protocol.Response{OK: true}
	default:
		return &protocol.Response{OK: false, Err: "Invalid command"}
	}
}
