package parser

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"github.com/yourname/gokvqueue/internal/proto"
)

var (
	reAdd    = regexp.MustCompile(`^\s*addItem\(\s*'([^']+)'\s*,\s*'([^']+)'\s*\)\s*$`)
	reDel    = regexp.MustCompile(`^\s*deleteItem\(\s*'([^']+)'\s*\)\s*$`)
	reGet    = regexp.MustCompile(`^\s*getItem\(\s*'([^']+)'\s*\)\s*$`)
	reGetAll = regexp.MustCompile(`^\s*getAllItems\(\s*\)\s*$`)
)

func ParseLine(line string) (proto.Message, error) {
	line = strings.TrimSpace(line)
	if line == "" {
		return proto.Message{}, fmt.Errorf("empty line")
	}
	if m := reAdd.FindStringSubmatch(line); m != nil {
		return proto.Message{Op: proto.OpAddItem, Key: m[1], Value: m[2]}, nil
	}
	if m := reDel.FindStringSubmatch(line); m != nil {
		return proto.Message{Op: proto.OpDeleteItem, Key: m[1]}, nil
	}
	if m := reGet.FindStringSubmatch(line); m != nil {
		return proto.Message{Op: proto.OpGetItem, Key: m[1]}, nil
	}
	if reGetAll.MatchString(line) {
		return proto.Message{Op: proto.OpGetAllItems}, nil
	}

	var msg proto.Message
	if err := json.Unmarshal([]byte(line), &msg); err == nil {
		if err := msg.Validate(); err == nil {
			return msg, nil
		}
	}
	return proto.Message{}, fmt.Errorf("invalid command: %s", line)
}

func ParseStream(b []byte) ([]proto.Message, error) {
	s := bufio.NewScanner(bytes.NewReader(b))
	res := make([]proto.Message, 0)
	for s.Scan() {
		line := s.Text()
		msg, err := ParseLine(line)
		if err != nil {
			if strings.TrimSpace(line) == "" {
				continue
			}
			return nil, err
		}
		res = append(res, msg)
	}
	return res, s.Err()
}
