package sokv

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"

	"github.com/nyan233/sokv/internal/directio"
)

func cipherHeaderMagic(magic []byte) string {
	if bytes.Equal(magic, controlMagic) {
		return encryptedControlMagic
	}
	return encryptedBankMagic
}

func (s *walFiles) header(magic []byte, a walAnchor) ([]byte, error) {
	if s.cipher == nil {
		return storageHeader(magic, a), nil
	}
	b := directio.Aligned(walBankHeaderSize)
	copy(b, cipherHeaderMagic(magic))
	copy(b[8:40], s.cipher.salt[:])
	if _, err := rand.Read(b[40:52]); err != nil {
		return nil, err
	}
	for i, v := range [...]uint64{a.Generation, a.Base, a.Bank, a.Checkpoint} {
		binary.LittleEndian.PutUint64(b[52+i*8:], v)
	}
	s.cipher.header.Seal(b[52:52], b[40:52], b[52:84], b[:40])
	return b, nil
}

func openStorageHeader(b, magic, key []byte) (walAnchor, *pageCipher, error) {
	if len(b) != walBankHeaderSize {
		return walAnchor{}, nil, ErrCorrupt
	}
	if bytes.Equal(b[:8], magic) {
		if len(key) != 0 {
			return walAnchor{}, nil, ErrEncryptionMode
		}
		a, err := readStorageHeader(b, magic)
		return a, nil, err
	}
	if string(b[:8]) != cipherHeaderMagic(magic) {
		return walAnchor{}, nil, ErrCorrupt
	}
	if len(key) == 0 {
		return walAnchor{}, nil, ErrEncryptionKeyRequired
	}
	var salt [32]byte
	copy(salt[:], b[8:40])
	c, err := newPageCipher(key, salt)
	if err != nil {
		return walAnchor{}, nil, err
	}
	for _, v := range b[100:] {
		if v != 0 {
			return walAnchor{}, nil, encryptionAuthError("storage header padding")
		}
	}
	var plain [32]byte
	if _, err := c.header.Open(plain[:0], b[40:52], b[52:100], b[:40]); err != nil {
		return walAnchor{}, nil, encryptionAuthError("storage header")
	}
	a := walAnchor{Generation: binary.LittleEndian.Uint64(plain[:]), Base: binary.LittleEndian.Uint64(plain[8:]), Bank: binary.LittleEndian.Uint64(plain[16:]), Checkpoint: binary.LittleEndian.Uint64(plain[24:])}
	// Reuse the same anchor invariants as the plaintext format.
	if _, err := readStorageHeader(storageHeader(magic, a), magic); err != nil {
		return walAnchor{}, nil, err
	}
	return a, c, nil
}
