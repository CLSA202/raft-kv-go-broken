package raft

import (
	"os"
	"path/filepath"
)

// Storage is a simple persistence interface for Raft state
type Storage interface {
	Save(data []byte) error
	Load() ([]byte, error)
}

// FileStorage implements Storage using a local file
type FileStorage struct {
	path string
}

// NewFileStorage creates a FileStorage at the given path
func NewFileStorage(dir, nodeID string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	return &FileStorage{
		path: filepath.Join(dir, "raft-state-"+nodeID+".json"),
	}, nil
}

func (f *FileStorage) Save(data []byte) error {
	// Write to temp file then rename for atomicity
	tmp := f.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0644); err != nil {
		return err
	}
	return os.Rename(tmp, f.path)
}

func (f *FileStorage) Load() ([]byte, error) {
	data, err := os.ReadFile(f.path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	return data, err
}
