package sokv

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

var (
	ErrEncryptionKey         = errors.New("sokv: encryption requires a 32-byte raw key")
	ErrEncryptionKeyRequired = errors.New("sokv: encrypted database requires a key")
	ErrEncryptionAuth        = errors.New("sokv: wrong encryption key or damaged encrypted storage")
	ErrEncryptionMode        = errors.New("sokv: cannot open a plaintext database with an encryption key; create a new encrypted database")
)

const encryptedPageMagic = "SOKVPE01"
const encryptedWALMagic = "SOKVWE01"
const encryptedControlMagic = "SOKVCE01"
const encryptedBankMagic = "SOKVBE01"
const encryptedWALOverhead = 48 // 32-byte envelope, 16-byte GCM tag

// pageCipher is immutable and shared by this file's pager and WAL. Each domain
// gets an independent AES-256 key, bound to a random salt persisted in both
// control slots and WAL bank headers. The caller supplies entropy, not a password.
type pageCipher struct {
	salt              [32]byte
	page, wal, header cipher.AEAD
}

func newPageCipher(key []byte, salt [32]byte) (*pageCipher, error) {
	if len(key) != 32 {
		return nil, ErrEncryptionKey
	}
	c := &pageCipher{salt: salt}
	for domain, dst := range map[string]*cipher.AEAD{"page": &c.page, "wal": &c.wal, "header": &c.header} {
		mac := hmac.New(sha256.New, key)
		mac.Write([]byte("sokv/aes-256-gcm/v1/" + domain + "\x00"))
		mac.Write(salt[:])
		derived := mac.Sum(nil)
		block, err := aes.NewCipher(derived)
		clear(derived)
		if err != nil {
			return nil, err
		}
		*dst, err = cipher.NewGCM(block)
		if err != nil {
			return nil, err
		}
	}
	return c, nil
}

func encryptionAuthError(kind string) error {
	return fmt.Errorf("%w: %w (%s)", ErrCorrupt, ErrEncryptionAuth, kind)
}

func pageAAD(id uint64) [16]byte {
	var aad [16]byte
	copy(aad[:], encryptedPageMagic)
	binary.LittleEndian.PutUint64(aad[8:], id)
	return aad
}

// sealPage reuses redundant/unused v07 header bytes, keeping all 8128 payload
// bytes and the 8192-byte physical page. It only accepts a private flush image.
// Envelope: magic[8], random nonce[12], ciphertext[8156], tag[16]. Page identity
// is authenticated as AAD; the v07 magic/checksum/identity are reconstructed.
func (c *pageCipher) sealPage(b []byte, id uint64) error {
	if len(b) != PageSize || !bytes.Equal(b[:8], pageMagic) ||
		binary.LittleEndian.Uint64(b[24:]) != id ||
		binary.LittleEndian.Uint32(b[8:]) != crc32.Checksum(b[12:], checksumTable) ||
		binary.LittleEndian.Uint32(b[12:]) != 0 || binary.LittleEndian.Uint32(b[20:]) != 0 || binary.LittleEndian.Uint64(b[56:]) != 0 {
		return ErrCorrupt
	}
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	var fields [28]byte
	copy(fields[:4], b[16:20])
	copy(fields[4:], b[32:56])
	copy(b[48:], b[64:])
	copy(b[20:48], fields[:])
	copy(b[:8], encryptedPageMagic)
	copy(b[8:20], nonce[:])
	aad := pageAAD(id)
	c.page.Seal(b[20:20], b[8:20], b[20:PageSize-16], aad[:])
	return nil
}

func (c *pageCipher) openPage(b []byte, id uint64) error {
	if len(b) != PageSize || string(b[:8]) != encryptedPageMagic {
		return encryptionAuthError("page envelope")
	}
	aad := pageAAD(id)
	if _, err := c.page.Open(b[20:20], b[8:20], b[20:], aad[:]); err != nil {
		return encryptionAuthError("page")
	}
	var fields [28]byte
	copy(fields[:], b[20:48])
	copy(b[64:], b[48:PageSize-16])
	clear(b[:64])
	copy(b, pageMagic)
	copy(b[16:20], fields[:4])
	copy(b[32:56], fields[4:])
	binary.LittleEndian.PutUint64(b[24:], id)
	binary.LittleEndian.PutUint32(b[8:], crc32.Checksum(b[12:], checksumTable))
	return nil
}

// WAL AEAD does not bind the physical offset/bank: rotation copies immutable
// authenticated blocks unchanged. LSNs and record contents are inside the AEAD.
func (c *pageCipher) sealWAL(b []byte) error {
	if len(b) < encryptedWALOverhead+logBlockHeaderSize ||
		int(binary.LittleEndian.Uint32(b[16:])) > len(b)-encryptedWALOverhead-logBlockHeaderSize {
		return ErrCorrupt
	}
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	copy(b[32:], b[:len(b)-encryptedWALOverhead])
	clear(b[:32])
	copy(b, encryptedWALMagic)
	binary.LittleEndian.PutUint32(b[8:], uint32(len(b)))
	copy(b[16:28], nonce[:])
	c.wal.Seal(b[32:32], b[16:28], b[32:len(b)-16], b[:16])
	return nil
}

func (c *pageCipher) openWALBlock(b []byte) error {
	if len(b) < encryptedWALOverhead+logBlockHeaderSize || string(b[:8]) != encryptedWALMagic ||
		int(binary.LittleEndian.Uint32(b[8:])) != len(b) ||
		binary.LittleEndian.Uint32(b[12:]) != 0 || binary.LittleEndian.Uint32(b[28:]) != 0 {
		return encryptionAuthError("WAL envelope")
	}
	if _, err := c.wal.Open(b[32:32], b[16:28], b[32:], b[:16]); err != nil {
		return encryptionAuthError("WAL block")
	}
	copy(b, b[32:len(b)-16])
	clear(b[len(b)-encryptedWALOverhead:])
	return nil
}

func (w *wal) cipherOverhead() int {
	if w.cipher != nil {
		return encryptedWALOverhead
	}
	return 0
}

func (w *wal) blockLength(b []byte) (int, error) {
	if w.cipher != nil {
		if string(b[:8]) != encryptedWALMagic {
			return 0, encryptionAuthError("WAL magic")
		}
		return int(binary.LittleEndian.Uint32(b[8:])), nil
	}
	if !bytes.Equal(b[:8], walBlockMagic) {
		return 0, ErrCorrupt
	}
	return int(binary.LittleEndian.Uint32(b[12:])), nil
}
