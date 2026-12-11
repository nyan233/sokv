package sokv

import (
	"bytes"
	"errors"
	"testing"
)

// Public test material, never a suggested production key.
func cipherTestKey() []byte { return bytes.Repeat([]byte{0x93}, 32) }

func TestPageCipherFullCapacityAndAuthentication(t *testing.T) {
	c, err := newPageCipher(cipherTestKey(), [32]byte{1})
	must(t, err)
	payload := make([]byte, PageSize-pageHeaderSize)
	for i := range payload {
		payload[i] = byte(i)
	}
	for _, p := range []*diskPage{
		{kind: pageOverflow, id: 71, lsn: 91, right: 72, payload: payload},
		{kind: pageBranch, id: 71, lsn: 92, level: 4, high: []byte("z"), keys: [][]byte{[]byte("a"), []byte("b")}, refs: []uint64{5, 6, 7}},
	} {
		plain, err := encodePage(p)
		must(t, err)
		sealed := bytes.Clone(plain)
		must(t, c.sealPage(sealed, p.id))
		if len(sealed) != PageSize || bytes.Contains(sealed, payload[:64]) {
			t.Fatal("invalid encrypted page")
		}
		again := bytes.Clone(plain)
		must(t, c.sealPage(again, p.id))
		if bytes.Equal(again, sealed) {
			t.Fatal("page rewrite reused its nonce")
		}
		for _, at := range []int{0, 8, 19, 20, PageSize / 2, PageSize - 1} {
			bad := bytes.Clone(sealed)
			bad[at] ^= 1
			if err := c.openPage(bad, p.id); !errors.Is(err, ErrEncryptionAuth) || !errors.Is(err, ErrCorrupt) {
				t.Fatalf("tamper %d: %v", at, err)
			}
		}
		if err := c.openPage(bytes.Clone(sealed), p.id+1); !errors.Is(err, ErrEncryptionAuth) {
			t.Fatalf("page relocation: %v", err)
		}
		other, err := newPageCipher(cipherTestKey(), [32]byte{2})
		must(t, err)
		if err := other.openPage(bytes.Clone(sealed), p.id); !errors.Is(err, ErrEncryptionAuth) {
			t.Fatalf("cross-database substitution: %v", err)
		}
		wrong, err := newPageCipher(bytes.Repeat([]byte{1}, 32), c.salt)
		must(t, err)
		if err := wrong.openPage(bytes.Clone(sealed), p.id); !errors.Is(err, ErrEncryptionAuth) {
			t.Fatalf("wrong page key: %v", err)
		}
		must(t, c.openPage(sealed, p.id))
		if !bytes.Equal(sealed, plain) {
			t.Fatal("page round trip changed header or payload")
		}
		_, err = decodePage(sealed, p.id)
		must(t, err)
	}
}
