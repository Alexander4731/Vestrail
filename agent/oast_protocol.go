package agent

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Native Interactsh wire protocol: RSA registration, authenticated polling,
// RSA-OAEP wrapped AES key, and AES-CTR interaction records.
func oastJSON(ctx context.Context, method, endpoint string, payload any, out any) error {
	var body []byte
	var err error
	if payload != nil {
		body, err = json.Marshal(payload)
		if err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("OAST 服务请求失败: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("OAST 服务返回 HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, (2<<20)+1))
	if err != nil {
		return err
	}
	if len(data) > 2<<20 {
		return fmt.Errorf("OAST 响应超过 2 MiB")
	}
	return json.Unmarshal(data, out)
}

func randomOASTToken() string {
	var value [16]byte
	_, _ = rand.Read(value[:])
	return hex.EncodeToString(value[:])
}

func registerOAST(ctx context.Context, server, label string, intentID int64) (oastEntry, error) {
	server = strings.TrimRight(strings.TrimSpace(server), "/")
	if server == "" {
		server = "https://oast.fun"
	}
	u, err := url.Parse(server)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return oastEntry{}, fmt.Errorf("OAST 地址必须是有效的 Interactsh HTTP(S) 服务地址")
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return oastEntry{}, err
	}
	public, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		return oastEntry{}, err
	}
	now := time.Now()
	entry := oastEntry{Label: strings.TrimSpace(label), Server: server, CorrelationID: randomOASTToken()[:20], Secret: randomOASTToken(), PrivateKey: x509.MarshalPKCS1PrivateKey(key), CreatedAt: now, ExpiresAt: now.Add(24 * time.Hour), IntentID: intentID}
	entry.Token = entry.CorrelationID + randomOASTToken()[:13]
	entry.Domain = entry.Token + "." + u.Hostname()
	request := map[string]string{"public-key": base64.StdEncoding.EncodeToString(pem.EncodeToMemory(&pem.Block{Type: "RSA PUBLIC KEY", Bytes: public})), "secret-key": entry.Secret, "correlation-id": entry.CorrelationID}
	var response struct {
		Message string `json:"message"`
	}
	if err := oastJSON(ctx, http.MethodPost, server+"/register", request, &response); err != nil {
		return oastEntry{}, err
	}
	if response.Message != "registration successful" {
		return oastEntry{}, fmt.Errorf("Interactsh 未确认注册成功")
	}
	return entry, nil
}

func decryptOAST(private *rsa.PrivateKey, encryptedKey, message string) ([]byte, error) {
	wrapped, err := base64.StdEncoding.DecodeString(encryptedKey)
	if err != nil {
		return nil, err
	}
	key, err := rsa.DecryptOAEP(sha256.New(), rand.Reader, private, wrapped, nil)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	data, err := base64.StdEncoding.DecodeString(message)
	if err != nil {
		return nil, err
	}
	if len(data) < aes.BlockSize {
		return nil, fmt.Errorf("OAST 密文不完整")
	}
	plain := make([]byte, len(data)-aes.BlockSize)
	cipher.NewCTR(block, data[:aes.BlockSize]).XORKeyStream(plain, data[aes.BlockSize:])
	if !json.Valid(plain) {
		return nil, fmt.Errorf("OAST 交互记录不是有效 JSON")
	}
	return plain, nil
}

func pollOAST(ctx context.Context, entry *oastEntry) (bool, error) {
	var response struct {
		Data   []string `json:"data"`
		AESKey string   `json:"aes_key"`
		Extra  []string `json:"extra"`
	}
	endpoint := entry.Server + "/poll?" + url.Values{"id": {entry.CorrelationID}, "secret": {entry.Secret}}.Encode()
	if err := oastJSON(ctx, http.MethodGet, endpoint, nil, &response); err != nil {
		return false, err
	}
	key, err := x509.ParsePKCS1PrivateKey(entry.PrivateKey)
	if err != nil {
		return false, fmt.Errorf("OAST 注册私钥损坏")
	}
	messages := make([][]byte, 0, len(response.Data)+len(response.Extra))
	for _, item := range response.Data {
		plain, err := decryptOAST(key, response.AESKey, item)
		if err != nil {
			return false, fmt.Errorf("OAST 记录解密失败: %w", err)
		}
		messages = append(messages, plain)
	}
	for _, item := range response.Extra {
		messages = append(messages, []byte(item))
	}
	seen := map[[32]byte]bool{}
	for _, item := range entry.Interactions {
		seen[sha256.Sum256(item)] = true
	}
	for _, item := range messages {
		var interaction struct {
			FullID   string `json:"full-id"`
			UniqueID string `json:"unique-id"`
		}
		if json.Unmarshal(item, &interaction) != nil {
			return false, fmt.Errorf("OAST 记录格式错误")
		}
		if !strings.Contains(strings.ToLower(interaction.FullID), strings.ToLower(entry.Token)) && !strings.EqualFold(interaction.UniqueID, entry.Token) {
			continue
		}
		hash := sha256.Sum256(item)
		if !seen[hash] {
			entry.Interactions = append(entry.Interactions, json.RawMessage(item))
			seen[hash] = true
		}
	}
	truncated := len(entry.Interactions) > 256
	if truncated {
		entry.Interactions = entry.Interactions[len(entry.Interactions)-256:]
	}
	return truncated, nil
}
