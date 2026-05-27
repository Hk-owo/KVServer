package server

import (
	"KVServer/internal/protocol"
	"KVServer/internal/storage"
	"fmt"
	"net"
)

type Server struct {
	addr    string
	handler *Handler
	applyCh chan protocol.ApplyMsg
}

func NewServer(addr string, storage *storage.MemoryStorage, applyCh chan protocol.ApplyMsg) *Server {
	handler := NewHandler(storage)
	return &Server{addr: addr, handler: handler, applyCh: applyCh}
}

func (server *Server) Run() error {
	ln, err := net.Listen("tcp", server.addr)
	if err != nil {
		return fmt.Errorf("server: failed to listen on %s: %v", server.addr, err)
	}
	defer ln.Close()

	fmt.Printf("server: listening on %s\n", server.addr)

	for {
		conn, err := ln.Accept()
		if err != nil {
			fmt.Printf("accept error: %v\n", err)
			continue
		}
		go server.handler.Handle(conn)
	}
}
