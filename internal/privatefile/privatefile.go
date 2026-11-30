// Package privatefile stores small local secrets with authenticated encryption.
// The local key must be backed up with the state and excluded from public exports.
package privatefile

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
)

var mu sync.Mutex
var magic = []byte("VESTRAIL-PRIVATE-1\n")

func Read(path string) ([]byte, error) {
	mu.Lock()
	defer mu.Unlock()
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if !bytes.HasPrefix(data, magic) {
		return nil, errors.New("invalid private state format")
	}
	key, err := os.ReadFile(path + ".key")
	if err != nil {
		return nil, errors.New("private state key unavailable; existing state retained")
	}
	aead, err := NewAEAD(key)
	if err != nil {
		return nil, err
	}
	data = data[len(magic):]
	if len(data) < aead.NonceSize() {
		return nil, errors.New("truncated private state")
	}
	return aead.Open(nil, data[:aead.NonceSize()], data[aead.NonceSize():], magic)
}

func Write(path string, data []byte) error {
	mu.Lock()
	defer mu.Unlock()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	key, err := os.ReadFile(path + ".key")
	if os.IsNotExist(err) {
		if _, stateErr := os.Stat(path); !os.IsNotExist(stateErr) {
			return errors.New("private state exists without its key; refusing to replace it")
		}
		key = make([]byte, 32)
		if _, err = rand.Read(key); err != nil {
			return err
		}
		file, createErr := os.OpenFile(path+".key", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if createErr != nil {
			return createErr
		}
		_, err = file.Write(key)
		if err == nil {
			err = file.Sync()
		}
		closeErr := file.Close()
		if err == nil {
			err = closeErr
		}
	}
	if err != nil {
		return err
	}
	aead, err := NewAEAD(key)
	if err != nil {
		return err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return err
	}
	sealed := append(append([]byte{}, magic...), nonce...)
	sealed = aead.Seal(sealed, nonce, data, magic)
	return AtomicWrite(path, sealed, 0o600)
}

func NewAEAD(key []byte) (cipher.AEAD, error) {
	if len(key) != 32 {
		return nil, errors.New("AES-256 requires a 32-byte key")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// AtomicWrite keeps the previous valid file intact if writing is interrupted.
func AtomicWrite(path string, data []byte, mode os.FileMode) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".state-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if err = file.Chmod(mode); err == nil {
		_, err = file.Write(data)
	}
	if err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(file.Name(), path)
}
