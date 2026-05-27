package raft

import (
	pb "KVServer/api/raft"
)

// 快照生成与恢复
func (rf *Raft) ResetSnapshotPending(peerId int64) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.snapshotPending[peerId] = false
}

func (rf *Raft) ResetSnapshotting() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.snapshotting = false
}

func (rf *Raft) Snapshot(index uint64, data []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if index <= rf.log[0].Index {
		return
	}

	offset := rf.logIndex(index)
	if offset >= uint64(len(rf.log)) {
		return
	}

	newLog := []*pb.Entry{{Index: index, Term: rf.log[offset].Term}}
	newLog = append(newLog, rf.log[offset+1:]...)
	rf.log = newLog

	rf.persister.SaveSnapshot(data, index)
	rf.persist()
}

func (rf *Raft) SnapshotDone(peerId int64, lastIndex uint64) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	//log.Printf("node %d InstallDone, lastIndex=%d", rf.me, lastIndex)
	rf.snapshotPending[peerId] = false
	rf.nextIndex[peerId] = lastIndex + 1
	rf.matchIndex[peerId] = lastIndex
}

func (rf *Raft) InstallDone(lastIndex uint64) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if lastIndex > rf.lastApplied {
		rf.lastApplied = lastIndex
	}
	if lastIndex > rf.lastCommitIndex {
		rf.lastCommitIndex = lastIndex
	}
	rf.trimLogLocked(lastIndex)
}

func (rf *Raft) trimLogLocked(index uint64) {
	if index <= rf.log[0].Index {
		return
	}
	offset := rf.logIndex(index)
	if offset >= uint64(len(rf.log)) {
		return
	}
	newLog := []*pb.Entry{{Index: index, Term: rf.log[offset].Term}}
	newLog = append(newLog, rf.log[offset+1:]...)
	rf.log = newLog
	rf.persist()
	rf.snapshotting = false
}

func (rf *Raft) TrimLog(index uint64) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.trimLogLocked(index)
}
