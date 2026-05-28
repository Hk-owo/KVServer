package server

import (
	pb "KVServer/api/kv"
	"KVServer/internal/protocol"
	"KVServer/internal/raft"
	"KVServer/internal/storage"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/reflection"
)

type KVGRPCServer struct {
	pb.UnimplementedKVServer
	raft    *raft.Raft
	storage *storage.MemoryStorage
}

func NewGPRCServer(raft *raft.Raft, storage *storage.MemoryStorage) *KVGRPCServer {
	return &KVGRPCServer{raft: raft, storage: storage}
}

func (server *KVGRPCServer) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	val, err := server.storage.Get(req.Key)
	if err != nil {
		if errors.Is(err, storage.ErrKeyNotFound) {
			return &pb.GetResponse{Ok: false, Error: "key not found"}, nil
		}
		return &pb.GetResponse{Ok: false, Error: err.Error()}, err
	}
	return &pb.GetResponse{Ok: true, Value: val}, nil
}

func (server *KVGRPCServer) Set(ctx context.Context, req *pb.SetRequest) (*pb.SetResponse, error) {
	cmd := protocol.Command{Cmd: protocol.CmdSet, Key: req.Key, Value: req.Value}
	data, err := json.Marshal(cmd)
	if err != nil {
		return &pb.SetResponse{Ok: false, Error: err.Error()}, err
	}
	if err = server.raft.Propose(data); err != nil {
		return &pb.SetResponse{Ok: false, Error: err.Error()}, err
	}
	return &pb.SetResponse{Ok: true}, nil
}

func (server *KVGRPCServer) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	cmd := protocol.Command{Cmd: protocol.CmdDel, Key: req.Key}
	data, err := json.Marshal(cmd)
	if err != nil {
		return &pb.DeleteResponse{Ok: false, Error: err.Error()}, err
	}
	if err = server.raft.Propose(data); err != nil {
		return &pb.DeleteResponse{Ok: false, Error: err.Error()}, err
	}
	return &pb.DeleteResponse{Ok: true}, nil
}

func (server *KVGRPCServer) InstallSnapshot(ctx context.Context, req *pb.SnapshotRequest) (*pb.SnapshotResponse, error) {
	if err := server.storage.LoadFromSnapshot(req.Data); err != nil {
		return &pb.SnapshotResponse{Ok: false, Error: err.Error()}, err
	}
	server.raft.InstallDone(req.LastIndex)
	return &pb.SnapshotResponse{Ok: true}, nil
}

func RunGPRCServer(addr string, kvServer *KVGRPCServer) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("could not listen on %s: %v", addr, err)
	}
	grpcServer := grpc.NewServer()
	pb.RegisterKVServer(grpcServer, kvServer)
	reflection.Register(grpcServer)
	fmt.Printf("gRPC server listening on %s\n", addr)
	return grpcServer.Serve(ln)
}

func (server *KVGRPCServer) SendSnapshot(kvAddr string, lastIndex uint64, data []byte) error {
	conn, err := grpc.Dial(kvAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("dial %s failed: %w", kvAddr, err)
	}
	defer conn.Close()

	client := pb.NewKVClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err = client.InstallSnapshot(ctx, &pb.SnapshotRequest{
		LastIndex: lastIndex,
		Data:      data,
	})
	return err
}
