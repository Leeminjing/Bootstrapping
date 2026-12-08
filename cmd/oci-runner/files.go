package main

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
)

const filePayloadLimit = 20 << 20

func writeFiles(root *os.Root, files map[string][]byte) error {
	for name, data := range files {
		local, err := relativeName(name)
		if err != nil {
			return err
		}
		if err := root.MkdirAll(filepath.Dir(local), 0755); err != nil {
			return err
		}
		temp, err := newTempName()
		if err != nil {
			return err
		}
		if err := replaceFile(root, local, temp, data); err != nil {
			return err
		}
	}
	return nil
}

func newTempName() (string, error) {
	var random [16]byte
	_, err := rand.Read(random[:])
	return ".runner-" + hex.EncodeToString(random[:]), err
}

func replaceFile(root *os.Root, name, temp string, data []byte) error {
	fd, err := root.OpenFile(temp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return err
	}
	defer root.Remove(temp)
	if _, err := fd.Write(data); err != nil {
		return errors.Join(err, fd.Close())
	}
	if err := fd.Close(); err != nil {
		return err
	}
	return root.Rename(temp, name)
}

func readFiles(root *os.Root, selected []string, all bool) (map[string][]byte, error) {
	if all {
		if err := fs.WalkDir(root.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !entry.IsDir() {
				selected = append(selected, name)
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	files := make(map[string][]byte, len(selected))
	remaining := int64(filePayloadLimit)
	for _, path := range selected {
		name, err := relativeName(path)
		if err != nil {
			return nil, err
		}
		data, err := regularContent(root, name, remaining)
		if err != nil {
			return nil, fmt.Errorf("read workspace file %q: %w", path, err)
		}
		files[path] = data
		remaining -= int64(len(data))
	}
	return files, nil
}

func regularContent(root *os.Root, path string, remaining int64) ([]byte, error) {
	info, err := root.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("artifact must be a regular file")
	}
	if info.Size() > remaining {
		return nil, errors.New("workspace collection exceeds the message limit")
	}
	file, err := openNonblocking(root, path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err = file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("artifact changed while being read")
	}
	data, err := io.ReadAll(io.LimitReader(file, remaining+1))
	if int64(len(data)) > remaining {
		return nil, errors.New("workspace collection exceeds the message limit")
	}
	return data, err
}
