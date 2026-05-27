package protocol

import (
	"errors"
	"strings"
)

type Type string

const (
	CmdGet Type = "GET"
	CmdSet Type = "SET"
	CmdDel Type = "DEL"
)

type ApplyMsg struct {
	// 普通日志
	Index   uint64
	Command []byte

	// 快照
	IsSnapshot    bool
	SnapshotData  []byte // 非 nil 表示来自 InstallSnapshot，nil 表示本地触发
	SnapshotIndex uint64
}

type Command struct {
	Cmd   Type
	Key   string
	Value string
}

type Response struct {
	OK    bool
	Value string
	Err   string
}

var ErrInvalidCommand = errors.New("invalid command")

func ParseCommand(line string) (*Command, error) {
	parts := strings.Fields(line)
	if len(parts) == 0 {
		return nil, ErrInvalidCommand
	}

	cmd := Type(strings.ToUpper(parts[0]))
	switch cmd {
	case CmdGet:
		if len(parts) < 2 {
			return nil, ErrInvalidCommand
		}
		return &Command{Cmd: cmd, Key: parts[1]}, nil
	case CmdSet:
		if len(parts) < 3 {
			return nil, ErrInvalidCommand
		}
		return &Command{Cmd: cmd, Key: parts[1], Value: parts[2]}, nil
	case CmdDel:
		if len(parts) < 2 {
			return nil, ErrInvalidCommand
		}
		return &Command{Cmd: cmd, Key: parts[1]}, nil
	default:
		return nil, ErrInvalidCommand
	}
}

func FormatResponse(resp *Response) string {
	if !resp.OK {
		return "ERR " + resp.Err + "\n"
	}
	if resp.Value != "" {
		return "OK " + resp.Value + "\n"
	}
	return "OK\n"
}
