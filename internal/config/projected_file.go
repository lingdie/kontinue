package config

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
)

// ProjectedFile follows atomic renames and Kubernetes Secret volume symlinks.
// Values returned by Get are shared and must be treated as immutable.
type ProjectedFile[T any] struct {
	path  string
	parse func([]byte) (T, error)
	mu    sync.Mutex
	info  os.FileInfo
	value T
}

func OpenProjectedFile[T any](path string, parse func([]byte) (T, error)) (*ProjectedFile[T], error) {
	f := &ProjectedFile[T]{path: path, parse: parse}
	if _, err := f.Get(); err != nil {
		return nil, err
	}
	return f, nil
}

func (f *ProjectedFile[T]) Get() (T, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var zero T
	info, err := os.Stat(f.path)
	if err != nil {
		return zero, err
	}
	if !info.Mode().IsRegular() {
		return zero, errors.New("credential path must name a regular file")
	}
	if f.info != nil && os.SameFile(info, f.info) && info.ModTime().Equal(f.info.ModTime()) && info.Size() == f.info.Size() {
		return f.value, nil
	}
	file, err := os.Open(f.path)
	if err != nil {
		return zero, err
	}
	defer file.Close()
	// A projection can change between Stat and Open. Associate the parsed
	// value with the file descriptor we actually read.
	info, err = file.Stat()
	if err != nil {
		return zero, err
	}
	if !info.Mode().IsRegular() {
		return zero, errors.New("credential path must name a regular file")
	}
	data, err := io.ReadAll(file)
	if err != nil {
		return zero, err
	}
	value, err := f.parse(data)
	if err != nil {
		return zero, err
	}
	f.info, f.value = info, value
	return value, nil
}

// SecretList is an ordered credential list from a single Secret projection.
type SecretList [][]byte

func NewSecretListFile(path string) *ProjectedFile[SecretList] {
	return &ProjectedFile[SecretList]{path: path, parse: func(data []byte) (SecretList, error) {
		var entries []string
		if err := json.Unmarshal(data, &entries); err != nil || len(entries) == 0 {
			return nil, errors.New("credentials must be a nonempty JSON array of strings")
		}
		keys := make(SecretList, 0, len(entries))
		for _, key := range entries {
			if strings.TrimSpace(key) == "" {
				return nil, errors.New("credential entry is empty")
			}
			keys = append(keys, []byte(key))
		}
		return keys, nil
	}}
}
