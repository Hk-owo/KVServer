package storage

import (
	pb "KVServer/api/raft"
	"bytes"
	"encoding/gob"
	"os"
	"path/filepath"
)

type PersistState struct {
	Term    uint64
	VoteFor int64
	Log     []*pb.Entry
}

type SnapshotState struct {
	Data      []byte
	LastIndex uint64
}

type Persister struct {
	persistPath  string
	snapshotPath string
}

func NewPersister(path string) *Persister {
	return &Persister{
		persistPath:  path,
		snapshotPath: path + ".snapshot",
	}
}

func (p *Persister) SaveState(term uint64, voteFor int64, log []*pb.Entry) error {
	state := PersistState{Term: term, VoteFor: voteFor, Log: log}
	return atomicWrite(p.persistPath, state)
}

func (p *Persister) LoadState() (term uint64, voteFor int64, log []*pb.Entry, err error) {
	data, err := os.ReadFile(p.persistPath)
	if err != nil {
		return 0, 0, nil, nil // 首次启动
	}
	var state PersistState
	if err = gob.NewDecoder(bytes.NewBuffer(data)).Decode(&state); err != nil {
		return 0, 0, nil, err
	}
	return state.Term, state.VoteFor, state.Log, nil
}

func (p *Persister) SaveSnapshot(data []byte, lastIndex uint64) error {
	snap := SnapshotState{
		Data:      data,
		LastIndex: lastIndex,
	}
	return atomicWrite(p.snapshotPath, snap)
}

func (p *Persister) LoadSnapshot() (data []byte, lastIndex uint64, err error) {
	raw, err := os.ReadFile(p.snapshotPath)
	if err != nil {
		return nil, 0, nil // 没有快照，正常
	}
	var snap SnapshotState
	if err = gob.NewDecoder(bytes.NewBuffer(raw)).Decode(&snap); err != nil {
		return nil, 0, err
	}
	return snap.Data, snap.LastIndex, nil
}

func atomicWrite(path string, val any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(val); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, buf.Bytes(), 0644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
