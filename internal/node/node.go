package node

import (
	"KVServer/internal/config"
	"KVServer/internal/protocol"
	"KVServer/internal/raft"
	"KVServer/internal/server"
	"KVServer/internal/storage"
	"encoding/json"
	"fmt"
	"log"
)

type Node struct {
	cfg       *config.Config
	raft      *raft.Raft
	kvServer  *server.KVGRPCServer
	storage   *storage.MemoryStorage
	persister *storage.Persister
	handler   *server.Handler
	applyCh   chan protocol.ApplyMsg
}

func NewNode(cfg *config.Config) (*Node, error) {
	applyCh := make(chan protocol.ApplyMsg, 100)
	persister := storage.NewPersister(fmt.Sprintf("data/raft-%d.bin", cfg.Server.NodeID))
	transport := raft.NewTransport()

	for id, peer := range cfg.Peers {
		if err := transport.AddPeer(id, peer.RaftAddr, peer.KVAddr); err != nil {
			return nil, fmt.Errorf("add peer %d failed: %w", id, err)
		}
	}

	mem := storage.NewMemoryStorage()
	raftNode := raft.NewRaft(cfg.Server.NodeID, transport, applyCh, persister)
	handler := server.NewHandler(mem)
	kvServer := server.NewGPRCServer(raftNode, mem)

	n := &Node{
		cfg:       cfg,
		raft:      raftNode,
		kvServer:  kvServer,
		storage:   mem,
		persister: persister,
		handler:   handler,
		applyCh:   applyCh,
	}
	transport.SetSnapshotHandler(n.sendSnapshot)

	return n, nil
}

func (n *Node) Start() error {
	if data, _, err := n.persister.LoadSnapshot(); err == nil && data != nil {
		if err := n.storage.LoadFromSnapshot(data); err != nil {
			log.Printf("node: restore snapshot failed: %v", err)
		}
	}

	if err := n.raft.StartGRPC(n.cfg.Server.RaftAddr); err != nil {
		return fmt.Errorf("raft grpc: %w", err)
	}
	n.raft.Run()

	go n.applyLoop()

	log.Printf("node %d starting, raft=%s grpc=%s",
		n.cfg.Server.NodeID, n.cfg.Server.RaftAddr, n.cfg.Server.GRPCAddr)

	return server.RunGPRCServer(n.cfg.Server.GRPCAddr, n.kvServer)
}

func (n *Node) Stop() {
	n.raft.Kill()
	n.raft.StopGRPC()
}

func (n *Node) applyLoop() {
	for msg := range n.applyCh {
		if msg.IsSnapshot {
			if msg.SnapshotData != nil {
				// 来自 InstallSnapshot，恢复状态机
				if err := n.storage.LoadFromSnapshot(msg.SnapshotData); err != nil {
					log.Printf("applyLoop: load snapshot failed: %v", err)
					n.raft.ResetSnapshotting()
					continue
				}
				if err := n.persister.SaveSnapshot(msg.SnapshotData, msg.SnapshotIndex); err != nil {
					log.Printf("applyLoop: save snapshot failed: %v", err)
					n.raft.ResetSnapshotting()
					continue
				}
			} else {
				// 本地日志过长，序列化存盘
				data, err := n.storage.Serialize()
				if err != nil {
					log.Printf("applyLoop: serialize failed: %v", err)
					continue
				}
				if err := n.persister.SaveSnapshot(data, n.raft.LastApplied()); err != nil {
					log.Printf("applyLoop: save snapshot failed: %v", err)
					continue
				}
				n.raft.TrimLog(n.raft.LastApplied())
			}
			continue
		}

		var cmd protocol.Command
		if err := json.Unmarshal(msg.Command, &cmd); err != nil {
			log.Printf("applyLoop: unmarshal failed: %v", err)
			continue
		}
		n.handler.Dispatch(&cmd)
	}
}

func (n *Node) sendSnapshot(peerId int64, _ uint64) {
	data, lastIndex, err := n.persister.LoadSnapshot()
	if err != nil || data == nil {
		// 本地问题，清除让流程重来
		n.raft.ResetSnapshotPending(peerId)
		return
	}
	//log.Printf("sendSnapshot: sending to peer %d, lastIndex=%d", peerId, lastIndex)
	peer := n.cfg.Peers[peerId]
	if err := n.kvServer.SendSnapshot(peer.KVAddr, lastIndex, data); err != nil {
		log.Printf("sendSnapshot: failed for peer %d: %v", peerId, err)
		// 保持 pending，等节点恢复
		return
	}
	n.raft.SnapshotDone(peerId, lastIndex)
}
