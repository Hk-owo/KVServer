package raft

import (
	pb "KVServer/api/raft"
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type PeerConn struct {
	client pb.RaftClient
	kvAddr string
}

type Transport struct {
	peers          map[int64]*PeerConn
	onNeedSnapshot func(peerId int64, lastIndex uint64) // 回调
}

func NewTransport() *Transport {
	return &Transport{peers: make(map[int64]*PeerConn)}
}

func (t *Transport) AddPeer(id int64, raftAddr string, kvAddr string) error {
	conn, err := grpc.Dial(raftAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("failed to connect peer %d at %s: %v", id, raftAddr, err)
	}
	t.peers[id] = &PeerConn{
		client: pb.NewRaftClient(conn),
		kvAddr: kvAddr,
	}
	return nil
}

func (t *Transport) replicateToPeer(raft *Raft, id int64, peer *PeerConn) {
	// 调用时已持有锁
	//log.Printf("node %d replicateToPeer peer=%d nextIndex=%d log[0].Index=%d snapshotPending=%v",
	//	raft.me, id, raft.nextIndex[id], raft.log[0].Index, raft.snapshotPending[id])
	// 检查是否需要快照
	if raft.nextIndex[id] <= raft.log[0].Index {
		if raft.snapshotPending[id] {
			// 发空心跳维持连接，不重复触发快照
			req := &pb.AppendEntriesRequest{
				Term:         raft.term,
				LeaderId:     raft.me,
				PrevLogIndex: raft.log[0].Index,
				PrevLogTerm:  raft.log[0].Term,
				Entries:      nil,
				LeaderCommit: raft.lastCommitIndex,
			}
			raft.mu.Unlock()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			peer.client.AppendEntries(ctx, req)
			return
		}
		raft.snapshotPending[id] = true
		lastIndex := raft.log[0].Index
		raft.mu.Unlock()
		t.SendInstallSnapshot(id, lastIndex)
		return
	}

	// 构造请求，包含缺失日志
	nextIndex := raft.nextIndex[id]
	if nextIndex == 0 {
		nextIndex = 1
	}
	prev := raft.logEntry(nextIndex - 1)
	entries := raft.log[raft.logIndex(nextIndex):]
	req := &pb.AppendEntriesRequest{
		Term:         raft.term,
		LeaderId:     raft.me,
		PrevLogIndex: prev.Index,
		PrevLogTerm:  prev.Term,
		Entries:      entries,
		LeaderCommit: raft.lastCommitIndex,
	}
	raft.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	resp, err := peer.client.AppendEntries(ctx, req)
	if err != nil {
		return
	}

	raft.mu.Lock()
	defer raft.mu.Unlock()

	if resp.Term > raft.term {
		raft.term = resp.Term
		raft.state = Follower
		raft.voteFor = -1
		raft.persist()
		return
	}

	if resp.Success {
		newMatch := req.PrevLogIndex + uint64(len(req.Entries))
		if newMatch > raft.matchIndex[id] {
			raft.matchIndex[id] = newMatch
			raft.nextIndex[id] = newMatch + 1
		}
		raft.advanceCommitIndex()
		// 节点重连后清除 snapshotPending，让下次心跳重新触发快照
		if raft.snapshotPending[id] {
			raft.snapshotPending[id] = false
		}
	} else {
		nextIndex := resp.ConflictIndex
		if resp.ConflictTerm != 0 {
			for i := uint64(len(raft.log)) - 1; i >= 1; i-- {
				if raft.log[i].Term == resp.ConflictTerm {
					nextIndex = i + 1
					break
				}
			}
		}
		if nextIndex == 0 {
			nextIndex = 1
		}
		raft.nextIndex[id] = nextIndex
	}
}

func (t *Transport) SendHeartBeat(raft *Raft, _ *pb.AppendEntriesRequest) {
	for id, peer := range t.peers {
		id := id
		peer := peer
		go func() {
			raft.mu.Lock()
			t.replicateToPeer(raft, id, peer)
		}()
	}
}

func (t *Transport) SendAppendEntries(peerId int64, request *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	response, err := t.peers[peerId].client.AppendEntries(ctx, request)
	if err != nil {
		return nil, err
	}
	return response, nil
}

func (t *Transport) SendInstallSnapshot(peerId int64, lastIndex uint64) {
	if t.onNeedSnapshot != nil {
		t.onNeedSnapshot(peerId, lastIndex)
	}
}

func (t *Transport) SendVoteRequest(raft *Raft, request *pb.RequestVoteRequest) {
	var vote uint64
	vote = 1
	for _, peer := range t.peers {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			res, err := peer.client.RequestVote(ctx, request)
			if err != nil {
				return
			}
			raft.mu.Lock()
			defer raft.mu.Unlock()
			if raft.term < res.Term {
				raft.term = res.Term
				raft.voteFor = -1
				raft.persist()
				raft.state = Follower
				return
			}
			if raft.state != Condinator || raft.term != request.Term {
				return
			}
			if res.VoteGranted {
				vote++
				if vote > uint64(len(t.peers))/2 {
					//fmt.Printf("node %d becoming leader\n", raft.me)
					raft.state = Leader
					for id := range raft.transport.peers {
						raft.nextIndex[id] = raft.lastLogIndex() + 1
						raft.matchIndex[id] = 0
						raft.snapshotPending[id] = false
					}
				}
			}
		}()
	}
}

func (t *Transport) ReplicateLog(raft *Raft, _ *pb.AppendEntriesRequest) {
	for id, peer := range t.peers {
		id := id
		peer := peer
		go func() {
			raft.mu.Lock()
			t.replicateToPeer(raft, id, peer)
		}()
	}
}

func (t *Transport) SetSnapshotHandler(fn func(peerId int64, lastIndex uint64)) {
	t.onNeedSnapshot = fn
}
