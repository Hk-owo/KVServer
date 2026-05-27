package raft

import (
	pb "KVServer/api/raft"
	"KVServer/internal/protocol"
	"KVServer/internal/storage"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
)

// 状态机主逻辑（选举、心跳、日志复制）
const (
	Leader = iota
	Condinator
	Follower
)

type Raft struct {
	pb.UnimplementedRaftServer
	grpcServer *grpc.Server

	mu        sync.Mutex
	me        int64
	transport *Transport
	state     int
	dead      int32

	persister       *storage.Persister
	log             []*pb.Entry
	voteFor         int64
	term            uint64
	snapshotting    bool
	snapshotPending map[int64]bool

	index uint64

	lastHeartbeat    time.Time
	heartBeatTimeOut time.Duration

	nextIndex  map[int64]uint64
	matchIndex map[int64]uint64

	lastCommitIndex uint64
	lastApplied     uint64

	maxLogLength uint64
	applyCh      chan protocol.ApplyMsg
}

func (rf *Raft) run() {
	go rf.applyLoop()
	go rf.heartBeat()
	for !rf.Killed() {
		rf.mu.Lock()
		state := rf.state
		lastHeartbeat := rf.lastHeartbeat
		timeout := rf.heartBeatTimeOut
		rf.mu.Unlock()

		switch state {
		case Follower:
			if time.Since(lastHeartbeat) > timeout {
				rf.CallVoteRequst()
			} else {
				time.Sleep(50 * time.Millisecond)
			}
		case Condinator:
			// 选举超时，重新发起
			if time.Since(lastHeartbeat) > timeout {
				rf.CallVoteRequst()
			} else {
				time.Sleep(50 * time.Millisecond)
			}
		case Leader:
			time.Sleep(100 * time.Millisecond)
		}
	}
}

func (rf *Raft) applyLoop() {
	for !rf.Killed() {
		rf.mu.Lock()
		if rf.lastCommitIndex > rf.lastApplied {
			if rf.lastApplied < rf.log[0].Index {
				rf.lastApplied = rf.log[0].Index // 从快照基点开始
			}
			for rf.lastCommitIndex > rf.lastApplied {
				if rf.lastApplied+1 > rf.lastLogIndex() {
					break
				}
				rf.lastApplied++
				entry := rf.logEntry(rf.lastApplied)
				msg := protocol.ApplyMsg{
					Index:   entry.Index,
					Command: entry.Data,
				}
				rf.mu.Unlock()
				rf.applyCh <- msg
				rf.mu.Lock()
			}
			// 日志超过阈值，通知上层做快照
			// 保证只有一个快照运行
			if uint64(len(rf.log)) > rf.maxLogLength && !rf.snapshotting {
				rf.snapshotting = true
				log.Printf("node %d triggering snapshot, logLen=%d", rf.me, len(rf.log))
				rf.mu.Unlock()
				rf.applyCh <- protocol.ApplyMsg{IsSnapshot: true}
				continue
			}
		} else {
			rf.mu.Unlock()
			time.Sleep(20 * time.Millisecond)
			continue
		}
		rf.mu.Unlock()
	}
}

func (rf *Raft) heartBeat() {
	for !rf.Killed() {
		rf.mu.Lock()
		state := rf.state
		rf.mu.Unlock()

		if state == Leader {
			rf.CallHeartBeat()
			time.Sleep(100 * time.Millisecond)
		} else {
			time.Sleep(50 * time.Millisecond)
		}
	}
}

func (rf *Raft) CallHeartBeat() {
	rf.mu.Lock()
	req := &pb.AppendEntriesRequest{
		Term:         rf.term,
		LeaderId:     rf.me,
		PrevLogIndex: rf.lastLogIndex(),
		PrevLogTerm:  rf.lastLogTerm(),
		Entries:      nil,
		LeaderCommit: rf.lastCommitIndex,
	}
	rf.mu.Unlock()

	go rf.transport.SendHeartBeat(rf, req)
}

func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	rf.mu.Lock()
	rf.state = Follower // 清掉 Leader 状态
	rf.mu.Unlock()
}

func (rf *Raft) Killed() bool {
	return atomic.LoadInt32(&rf.dead) == 1
}

func (rf *Raft) Propose(data []byte) error {
	rf.mu.Lock()
	if rf.state != Leader {
		rf.mu.Unlock()
		return fmt.Errorf("not leader")
	}
	entry := &pb.Entry{
		Term:  rf.term,
		Index: rf.lastLogIndex() + 1,
		Data:  data,
	}
	rf.log = append(rf.log, entry)
	rf.persist()

	req := &pb.AppendEntriesRequest{
		Term:         rf.term,
		LeaderId:     rf.me,
		PrevLogIndex: rf.lastLogIndex() - 1,
		PrevLogTerm:  rf.logEntry(rf.lastLogIndex() - 1).Term,
		Entries:      []*pb.Entry{entry},
		LeaderCommit: rf.lastCommitIndex,
	}
	rf.mu.Unlock()

	go rf.transport.ReplicateLog(rf, req)
	return nil
}

func (rf *Raft) persist() {
	err := rf.persister.SaveState(rf.term, rf.voteFor, rf.log)
	if err != nil {
		log.Printf("persist failed: %v", err)
	}
}

func (rf *Raft) CallVoteRequst() {
	rf.mu.Lock()
	req := &pb.RequestVoteRequest{
		Term:         rf.term + 1,
		CandidateId:  rf.me,
		LastLogIndex: rf.lastLogIndex(),
		LastLogTerm:  rf.lastLogTerm(),
	}
	rf.state = Condinator
	rf.voteFor = rf.me
	rf.term++
	rf.persist()
	rf.lastHeartbeat = time.Now()
	//fmt.Printf("node %d starting election, term %d\n", rf.me, rf.term)
	rf.mu.Unlock()

	rf.transport.SendVoteRequest(rf, req)
}

func (rf *Raft) advanceCommitIndex() {
	start := rf.lastCommitIndex + 1
	if start <= rf.log[0].Index {
		start = rf.log[0].Index + 1
	}
	for n := start; n <= rf.lastLogIndex(); n++ {
		if rf.logEntry(n).Term != rf.term {
			continue
		}
		count := 1
		for _, match := range rf.matchIndex {
			if match >= n {
				count++
			}
		}
		if count > (len(rf.matchIndex)+1)/2 {
			rf.lastCommitIndex = n
			//log.Printf("node %d commitIndex advanced to %d", rf.me, n)
		}
	}
}

func (rf *Raft) Transport() *Transport {
	return rf.transport
}

func (rf *Raft) Run() {
	go rf.run()
}

// 将全局 index 转换为 log 内部下标
func (rf *Raft) logIndex(globalIndex uint64) uint64 {
	return globalIndex - rf.log[0].Index
}

// 获取全局 index 对应的 Entry
func (rf *Raft) logEntry(globalIndex uint64) *pb.Entry {
	return rf.log[rf.logIndex(globalIndex)]
}

func (rf *Raft) lastLogIndex() uint64 {
	return rf.log[0].Index + uint64(len(rf.log)) - 1
}

func (rf *Raft) lastLogTerm() uint64 {
	return rf.log[len(rf.log)-1].Term
}

func (rf *Raft) LastApplied() uint64 {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.lastApplied
}

func NewRaft(id int64, transport *Transport, applyCh chan protocol.ApplyMsg, persister *storage.Persister) *Raft {
	rf := &Raft{
		me:               id,
		transport:        transport,
		applyCh:          applyCh,
		persister:        persister,
		state:            Follower,
		snapshotting:     false,
		voteFor:          -1,
		lastHeartbeat:    time.Now(),
		heartBeatTimeOut: time.Duration(150+rand.Intn(150)) * time.Millisecond,
		log:              make([]*pb.Entry, 0),
		maxLogLength:     1000,
	}
	rf.nextIndex = make(map[int64]uint64)
	rf.matchIndex = make(map[int64]uint64)
	rf.snapshotPending = make(map[int64]bool)
	rf.log = []*pb.Entry{{Index: 0, Term: 0}}

	// 恢复持久化状态
	term, voteFor, log, err := persister.LoadState()
	if err == nil && term > 0 {
		rf.term = term
		rf.voteFor = voteFor
		rf.log = log
	}

	// 恢复快照状态
	if data, lastIndex, err := persister.LoadSnapshot(); err == nil && data != nil {
		rf.lastApplied = lastIndex
		rf.lastCommitIndex = lastIndex
	}

	return rf
}
