package media

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
)

const (
	aesGCMChunksMagic     = "aes256gcm-chunks"
	aesGCMChunksHeaderLen = 256
	aesGCMNonceSize       = 12
	aesGCMTagSize         = 16
	minAESGCMChunkSize    = 1024
	maxAESGCMChunkSize    = 16 << 20 // 16 MiB
)

// IsAESGCMChunks reports whether data begins with the 16-byte "aes256gcm-chunks" magic header.
func IsAESGCMChunks(data []byte) bool {
	return len(data) >= len(aesGCMChunksMagic) && string(data[:len(aesGCMChunksMagic)]) == aesGCMChunksMagic
}

// DecryptAESGCMChunks decrypts Douyin IM file attachments encrypted in the "aes256gcm-chunks"
// container format: a 256-byte header (magic at [0:16], little-endian uint32 chunkSize at [24:28])
// followed by sequential [12-byte GCM nonce][ciphertext <= chunkSize][16-byte GCM tag] chunks.
// Error messages never include skeyHex.
func DecryptAESGCMChunks(data []byte, skeyHex string) ([]byte, error) {
	if len(skeyHex) != 64 {
		return nil, errors.New("media: invalid skey length")
	}
	key, err := hex.DecodeString(skeyHex)
	if err != nil {
		return nil, errors.New("media: invalid skey hex encoding")
	}
	if len(data) < aesGCMChunksHeaderLen {
		return nil, errors.New("media: chunked payload shorter than header")
	}
	if !IsAESGCMChunks(data) {
		return nil, errors.New("media: invalid chunked encryption header magic")
	}
	chunkSize := binary.LittleEndian.Uint32(data[24:28])
	if chunkSize < minAESGCMChunkSize || chunkSize > maxAESGCMChunkSize {
		return nil, errors.New("media: invalid chunk size in header")
	}
	body := data[aesGCMChunksHeaderLen:]
	if len(body) == 0 {
		return nil, errors.New("media: chunked payload missing encrypted chunks")
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("media: aes cipher init failed")
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("media: aes-gcm init failed")
	}

	wireChunkSize := int(chunkSize) + aesGCMNonceSize + aesGCMTagSize
	out := make([]byte, 0, len(body))
	for pos := 0; pos < len(body); {
		end := min(pos+wireChunkSize, len(body))
		chunk := body[pos:end]
		if len(chunk) < aesGCMNonceSize+aesGCMTagSize {
			return nil, errors.New("media: truncated encrypted chunk")
		}
		plain, err := gcm.Open(nil, chunk[:aesGCMNonceSize], chunk[aesGCMNonceSize:], nil)
		if err != nil {
			return nil, errors.New("media: chunked aes-gcm authentication failed")
		}
		out = append(out, plain...)
		pos = end
	}
	return out, nil
}

// DecryptAESGCM decrypts Douyin encrypted image/poster payloads using AES-256-GCM
// (first 12 bytes = nonce, remaining bytes = ciphertext+tag).
// Error messages never include skeyHex.
func DecryptAESGCM(data []byte, skeyHex string) ([]byte, error) {
	if len(skeyHex) != 64 {
		return nil, errors.New("media: invalid skey length")
	}
	key, err := hex.DecodeString(skeyHex)
	if err != nil {
		return nil, errors.New("media: invalid skey hex encoding")
	}
	if len(data) <= 12 {
		return nil, errors.New("media: encrypted payload too short")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("media: aes cipher init failed")
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("media: aes-gcm init failed")
	}
	plain, err := gcm.Open(nil, data[:12], data[12:], nil)
	if err != nil {
		return nil, errors.New("media: aes-gcm authentication failed")
	}
	return plain, nil
}

// SniffMagic inspects magic bytes to detect MIME type and canonical file extension
// for JPEG, PNG, GIF, WebP, HEIC, and MP4 (falling back to http.DetectContentType).
func SniffMagic(b []byte) (mimeType string, ext string) {
	switch {
	case len(b) >= 3 && b[0] == 0xFF && b[1] == 0xD8 && b[2] == 0xFF:
		return "image/jpeg", "jpg"
	case len(b) >= 4 && bytes.Equal(b[:4], []byte{0x89, 'P', 'N', 'G'}):
		return "image/png", "png"
	case len(b) >= 4 && bytes.Equal(b[:4], []byte("GIF8")):
		return "image/gif", "gif"
	case len(b) >= 12 && bytes.Equal(b[:4], []byte("RIFF")) && bytes.Equal(b[8:12], []byte("WEBP")):
		return "image/webp", "webp"
	case len(b) >= 12 && bytes.Equal(b[4:8], []byte("ftyp")):
		brand := string(b[8:12])
		switch brand {
		case "heic", "heix", "hevc", "hevx", "mif1", "msf1", "heim", "heis":
			return "image/heic", "heic"
		default:
			return "video/mp4", "mp4"
		}
	}
	if len(b) == 0 {
		return "application/octet-stream", "bin"
	}
	detected := http.DetectContentType(b)
	switch detected {
	case "audio/mpeg":
		return "audio/mpeg", "mpeg"
	case "audio/ogg":
		return "audio/ogg", "ogg"
	case "video/mp4":
		return "video/mp4", "mp4"
	case "image/jpeg":
		return "image/jpeg", "jpg"
	case "image/png":
		return "image/png", "png"
	case "image/gif":
		return "image/gif", "gif"
	case "image/webp":
		return "image/webp", "webp"
	default:
		return detected, "bin"
	}
}
