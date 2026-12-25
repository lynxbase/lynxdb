package kafkaproto

import (
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"hash"
	"os"
	"strconv"
	"strings"
)

// TLSOptions configures TLS transport for Kafka broker connections.
type TLSOptions struct {
	Enabled            bool
	CAFile             string
	CertFile           string
	KeyFile            string
	KeyPEM             string
	InsecureSkipVerify bool
}

// BuildTLSConfig constructs a *tls.Config when Enabled is true (or nil when plaintext).
func (o TLSOptions) BuildTLSConfig() (*tls.Config, error) {
	if !o.Enabled && o.CAFile == "" && o.CertFile == "" {
		return nil, nil
	}
	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: o.InsecureSkipVerify,
	}
	if o.CAFile != "" {
		pemBytes, err := os.ReadFile(o.CAFile)
		if err != nil {
			return nil, fmt.Errorf("kafkaproto: read tls_ca_file %q: %w", o.CAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("kafkaproto: no valid PEM certificates in %q", o.CAFile)
		}
		cfg.RootCAs = pool
	}
	if o.CertFile != "" {
		certPEM, err := os.ReadFile(o.CertFile)
		if err != nil {
			return nil, fmt.Errorf("kafkaproto: read tls_cert_file %q: %w", o.CertFile, err)
		}
		var keyPEM []byte
		if o.KeyPEM != "" {
			keyPEM = []byte(o.KeyPEM)
		} else if o.KeyFile != "" {
			keyPEM, err = os.ReadFile(o.KeyFile)
			if err != nil {
				return nil, fmt.Errorf("kafkaproto: read tls_key_file %q: %w", o.KeyFile, err)
			}
		}
		cert, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return nil, fmt.Errorf("kafkaproto: load client TLS keypair: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}

	return cfg, nil
}

// SASLOptions configures Kafka SASL authentication.
type SASLOptions struct {
	Mechanism string // "", "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"
	Username  string
	Password  string
}

func (s SASLOptions) normalizedMechanism() string {
	return strings.ToUpper(strings.TrimSpace(s.Mechanism))
}

func authenticateSASL(call func(apiKey, apiVer int16, body []byte) ([]byte, error), opts SASLOptions) error {
	mech := opts.normalizedMechanism()
	if mech == "" {
		return nil
	}

	// Step 1: SaslHandshake v1 (API key 17, version 1).
	var hsReq WireEncoder
	hsReq.String(mech)
	hsResp, err := call(APISaslHandshake, 1, hsReq.Buf)
	if err != nil {
		return fmt.Errorf("sasl handshake: %w", err)
	}
	hd := NewWireDecoder(hsResp)
	errCode := hd.Int16()
	if hd.Err() != nil {
		return hd.Err()
	}
	if errCode != ErrCodeNone {
		return &BrokerError{Op: "SaslHandshake", Code: errCode}
	}

	sendAuthToken := func(token []byte) ([]byte, error) {
		var req WireEncoder
		req.Bytes(token)
		resp, cerr := call(APISaslAuthenticate, 0, req.Buf)
		if cerr != nil {
			return nil, cerr
		}
		ad := NewWireDecoder(resp)
		code := ad.Int16()
		errMsg := ad.NullableString()
		authBytes := ad.Bytes()
		if ad.Err() != nil {
			return nil, ad.Err()
		}
		if code != ErrCodeNone {
			return nil, &BrokerError{Op: "SaslAuthenticate", Code: code, Msg: errMsg}
		}

		return authBytes, nil
	}

	switch mech {
	case "PLAIN":
		token := make([]byte, 0, 2+len(opts.Username)+len(opts.Password))
		token = append(token, 0)
		token = append(token, opts.Username...)
		token = append(token, 0)
		token = append(token, opts.Password...)
		_, err := sendAuthToken(token)

		return err

	case "SCRAM-SHA-256":
		return authenticateSCRAM(sendAuthToken, opts.Username, opts.Password, sha256.New)

	case "SCRAM-SHA-512":
		return authenticateSCRAM(sendAuthToken, opts.Username, opts.Password, sha512.New)

	default:
		return fmt.Errorf("kafkaproto: unsupported SASL mechanism %q", opts.Mechanism)
	}
}

func authenticateSCRAM(
	exchange func([]byte) ([]byte, error),
	username, password string,
	newHash func() hash.Hash,
) error {
	var rawNonce [18]byte
	if _, err := rand.Read(rawNonce[:]); err != nil {
		return err
	}
	clientNonce := base64.RawURLEncoding.EncodeToString(rawNonce[:])
	escapedUser := strings.NewReplacer("=", "=3D", ",", "=2C").Replace(username)

	clientFirstBare := fmt.Sprintf("n=%s,r=%s", escapedUser, clientNonce)
	clientFirstMsg := "n,," + clientFirstBare

	serverFirstBytes, err := exchange([]byte(clientFirstMsg))
	if err != nil {
		return err
	}
	serverFirst := string(serverFirstBytes)
	attrs := parseSCRAMAttrs(serverFirst)
	serverNonce := attrs["r"]
	saltB64 := attrs["s"]
	iterStr := attrs["i"]
	if !strings.HasPrefix(serverNonce, clientNonce) || saltB64 == "" || iterStr == "" {
		return errors.New("kafkaproto: invalid SCRAM server-first-message")
	}
	salt, err := base64.StdEncoding.DecodeString(saltB64)
	if err != nil {
		return fmt.Errorf("kafkaproto: decode SCRAM salt: %w", err)
	}
	iters, err := strconv.Atoi(iterStr)
	if err != nil || iters < 1 || iters > 1_000_000 {
		return fmt.Errorf("kafkaproto: invalid SCRAM iteration count %q", iterStr)
	}

	hashLen := newHash().Size()
	saltedPassword, err := pbkdf2.Key(newHash, password, salt, iters, hashLen)
	if err != nil {
		return fmt.Errorf("kafkaproto: SCRAM pbkdf2: %w", err)
	}

	clientKey := scramHMAC(newHash, saltedPassword, []byte("Client Key"))
	storedKey := scramDigest(newHash, clientKey)

	clientFinalWithoutProof := "c=biws,r=" + serverNonce
	authMessage := clientFirstBare + "," + serverFirst + "," + clientFinalWithoutProof

	clientSig := scramHMAC(newHash, storedKey, []byte(authMessage))
	clientProof := make([]byte, len(clientKey))
	for i := range clientKey {
		clientProof[i] = clientKey[i] ^ clientSig[i]
	}

	clientFinal := clientFinalWithoutProof + ",p=" + base64.StdEncoding.EncodeToString(clientProof)
	serverFinalBytes, err := exchange([]byte(clientFinal))
	if err != nil {
		return err
	}

	serverAttrs := parseSCRAMAttrs(string(serverFinalBytes))
	if eMsg, hasErr := serverAttrs["e"]; hasErr {
		return fmt.Errorf("kafkaproto: SCRAM server error: %s", eMsg)
	}
	serverKey := scramHMAC(newHash, saltedPassword, []byte("Server Key"))
	wantServerSig := base64.StdEncoding.EncodeToString(scramHMAC(newHash, serverKey, []byte(authMessage)))
	if !hmac.Equal([]byte(serverAttrs["v"]), []byte(wantServerSig)) {
		return errors.New("kafkaproto: SCRAM server signature verification failed")
	}

	return nil
}

func parseSCRAMAttrs(msg string) map[string]string {
	out := make(map[string]string, 4)
	for part := range strings.SplitSeq(msg, ",") {
		if len(part) >= 2 && part[1] == '=' {
			out[part[:1]] = part[2:]
		}
	}

	return out
}

func scramHMAC(newHash func() hash.Hash, key, data []byte) []byte {
	mac := hmac.New(newHash, key)
	_, _ = mac.Write(data)

	return mac.Sum(nil)
}

func scramDigest(newHash func() hash.Hash, data []byte) []byte {
	h := newHash()
	_, _ = h.Write(data)

	return h.Sum(nil)
}
