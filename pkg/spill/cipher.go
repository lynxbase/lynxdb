package spill

// Cipher encrypts and decrypts spill chunk payloads on disk. It is nil in
// Apache-2.0 OSS builds and exists as the open-core extension seam for
// downstream KMS AES-256-GCM envelope encryption (lynxdb-enterprise) without
// modifying internal spill operators.
type Cipher interface {
	Seal(dst, plaintext []byte, frameSeq uint64) ([]byte, error)
	Open(dst, ciphertext []byte, frameSeq uint64) ([]byte, error)
}
