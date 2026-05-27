package raft

import (
	pb "KVServer/api/raft"
	"KVServer/internal/protocol"
	"context"
	"fmt"
	"net"
	"time"

	"google.golang.org/grpc"
)

func (s *Raft) RequestVote(ctx context.Context, req *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// 对方 term 更小，拒绝
	if req.Term < s.term {
		return &pb.RequestVoteResponse{Term: s.term, VoteGranted: false}, nil
	}

	// 对方 term 更大，更新自己
	if req.Term > s.term {
		s.term = req.Term
		s.state = Follower
		s.voteFor = -1
		s.persist()
	}

	// 已经投给别人了
	if s.voteFor != -1 && s.voteFor != req.CandidateId {
		return &pb.RequestVoteResponse{Term: s.term, VoteGranted: false}, nil
	}

	// 检查候选人日志是否至少和自己一样新
	var lastLogIndex, lastLogTerm uint64
	if len(s.log) > 0 {
		last := s.log[len(s.log)-1]
		lastLogIndex = last.Index
		lastLogTerm = last.Term
	}
	logOk := req.LastLogTerm > lastLogTerm ||
		(req.LastLogTerm == lastLogTerm && req.LastLogIndex >= lastLogIndex)
	if !logOk {
		return &pb.RequestVoteResponse{Term: s.term, VoteGranted: false}, nil
	}

	// 投票
	s.voteFor = req.CandidateId
	s.lastHeartbeat = time.Now()
	s.persist()
	return &pb.RequestVoteResponse{Term: s.term, VoteGranted: true}, nil
}

func (s *Raft) AppendEntries(ctx context.Context, req *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	if s.Killed() {
		return nil, fmt.Errorf("node is dead")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.Term < s.term {
		return &pb.AppendEntriesResponse{Term: s.term, Success: false}, nil
	}
	if req.Term > s.term {
		s.term = req.Term
		s.voteFor = -1
		s.persist()
	}
	s.state = Follower
	s.lastHeartbeat = time.Now()

	// 心跳
	if len(req.Entries) == 0 {
		if req.PrevLogIndex > s.lastLogIndex() {
			// 拒绝但仍然更新 commitIndex（只能推进到自己已知的范围）
			if req.LeaderCommit > s.lastCommitIndex {
				s.lastCommitIndex = min(req.LeaderCommit, s.lastLogIndex())
			}
			return &pb.AppendEntriesResponse{
				Term:          s.term,
				Success:       false,
				ConflictIndex: s.lastLogIndex() + 1,
				ConflictTerm:  0,
			}, nil
		}
		if req.LeaderCommit > s.lastCommitIndex {
			s.lastCommitIndex = min(req.LeaderCommit, s.lastLogIndex())
		}
		return &pb.AppendEntriesResponse{Term: s.term, Success: true}, nil
	}

	// 先判断 PrevLogIndex 是否超出范围
	if req.PrevLogIndex < s.log[0].Index {
		return &pb.AppendEntriesResponse{
			Term:          s.term,
			Success:       false,
			ConflictIndex: s.log[0].Index + 1,
			ConflictTerm:  0,
		}, nil
	}

	if req.PrevLogIndex > s.lastLogIndex() {
		return &pb.AppendEntriesResponse{
			Term:          s.term,
			Success:       false,
			ConflictIndex: s.lastLogIndex() + 1,
			ConflictTerm:  0,
		}, nil
	}

	entry := s.logEntry(req.PrevLogIndex)
	if entry.Term != req.PrevLogTerm {
		conflictTerm := entry.Term
		conflictIndex := req.PrevLogIndex
		for conflictIndex > s.log[0].Index+1 && s.logEntry(conflictIndex-1).Term == conflictTerm {
			conflictIndex--
		}
		s.persist()
		return &pb.AppendEntriesResponse{
			Term:          s.term,
			Success:       false,
			ConflictIndex: conflictIndex,
			ConflictTerm:  conflictTerm,
		}, nil
	}

	// 日志追加用 logIndex 转换
	localIdx := s.logIndex(req.PrevLogIndex)
	s.log = append(s.log[:localIdx+1], req.Entries...)
	s.persist()

	if req.LeaderCommit > s.lastCommitIndex {
		s.lastCommitIndex = min(req.LeaderCommit, s.log[len(s.log)-1].Index)
	}

	return &pb.AppendEntriesResponse{Term: s.term, Success: true}, nil
}

func (s *Raft) InstallSnapshot(ctx context.Context, req *pb.InstallSnapshotRequest) (*pb.InstallSnapshotResponse, error) {
	if s.Killed() {
		return nil, fmt.Errorf("node is dead")
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if req.Term < s.term {
		return &pb.InstallSnapshotResponse{Term: s.term}, nil
	}
	if req.Term > s.term {
		s.term = req.Term
		s.voteFor = -1
		s.persist()
	}
	s.state = Follower
	s.lastHeartbeat = time.Now()

	// 快照比本地还旧，忽略
	if req.LastIncludedIndex <= s.log[0].Index {
		return &pb.InstallSnapshotResponse{Term: s.term}, nil
	}

	// 通知上层恢复状态机
	s.applyCh <- protocol.ApplyMsg{
		IsSnapshot:    true,
		SnapshotData:  req.Data,
		SnapshotIndex: req.LastIncludedIndex,
	}

	return &pb.InstallSnapshotResponse{Term: s.term}, nil
}

func (rf *Raft) StartGRPC(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("raft grpc listen failed: %v", err)
	}

	s := grpc.NewServer()
	pb.RegisterRaftServer(s, rf)
	rf.grpcServer = s // 保存引用

	go s.Serve(ln)
	return nil
}

func (rf *Raft) StopGRPC() {
	if rf.grpcServer != nil {
		rf.grpcServer.GracefulStop()
	}
}
