package common

import (
	"fmt"
	"os"
	"time"
)

// Log writes the publication or delivery log of one process.
type Log struct {
	file *os.File
	id   string
}

// OpenLog creates the log at path, replacing any log left by an earlier run.
func OpenLog(path, id string) (*Log, error) {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	return &Log{file: file, id: id}, nil
}

// Write adds one line in a single write, so it survives SIGKILL and concurrent
// callers never mix their lines.
func (log *Log) Write(topic string, msgID uint32) error {
	line := fmt.Sprintf("%d %s %s %d\n", time.Now().UnixMilli(), log.id, topic, msgID)
	_, err := log.file.WriteString(line)
	return err
}

// Close closes the log file.
func (log *Log) Close() error {
	return log.file.Close()
}
