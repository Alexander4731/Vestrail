package agent

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func interactshFixture(t *testing.T) (*httptest.Server, func(string)) {
	t.Helper()
	var mu sync.Mutex
	var public *rsa.PublicKey
	var id, secret, token string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/register":
			var in map[string]string
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			encoded, err := base64.StdEncoding.DecodeString(in["public-key"])
			if err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			block, _ := pem.Decode(encoded)
			if block == nil {
				t.Error("missing public key")
				w.WriteHeader(400)
				return
			}
			parsed, err := x509.ParsePKIXPublicKey(block.Bytes)
			if err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			public = parsed.(*rsa.PublicKey)
			id, secret = in["correlation-id"], in["secret-key"]
			_ = json.NewEncoder(w).Encode(map[string]string{"message": "registration successful"})
		case "/poll":
			if r.URL.Query().Get("id") != id || r.URL.Query().Get("secret") != secret || public == nil {
				w.WriteHeader(403)
				return
			}
			key := make([]byte, 32)
			_, _ = rand.Read(key)
			wrapped, err := rsa.EncryptOAEP(sha256.New(), rand.Reader, public, key, nil)
			if err != nil {
				t.Error(err)
				w.WriteHeader(500)
				return
			}
			plain, _ := json.Marshal(map[string]string{"protocol": "dns", "full-id": token + ".fixture.test", "unique-id": token, "remote-address": "10.0.0.5"})
			block, _ := aes.NewCipher(key)
			data := make([]byte, aes.BlockSize+len(plain))
			_, _ = rand.Read(data[:aes.BlockSize])
			cipher.NewCTR(block, data[:aes.BlockSize]).XORKeyStream(data[aes.BlockSize:], plain)
			_ = json.NewEncoder(w).Encode(map[string]any{"aes_key": base64.StdEncoding.EncodeToString(wrapped), "data": []string{base64.StdEncoding.EncodeToString(data)}})
		default:
			w.WriteHeader(404)
		}
	}))
	return server, func(value string) { mu.Lock(); token = value; mu.Unlock() }
}
