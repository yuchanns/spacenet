// Package crypt provides Skynet-compatible spacenet.crypt, md5.core, and md5
// Lua modules.
package crypt

import (
	"crypto/des"
	"crypto/hmac"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math/bits"
	"time"

	"github.com/yuchanns/moelua"
	"github.com/yuchanns/spacenet/runtime/contrib"
)

const (
	paddingISO7816_4 = 0
	paddingPKCS7     = 1
	paddingCount     = 2

	dhPrime uint64 = 0xffffffffffffffc5
	dhGen   uint64 = 5
)

// New returns the crypt contrib (providing spacenet.crypt, md5.core, md5).
func New() *contrib.Contrib {
	return contrib.New("crypt",
		contrib.WithFS(subFS),
		contrib.WithPreload("spacenet.crypt", preloadCrypt),
		contrib.WithPreload("md5.core", preloadMD5Core),
	)
}

func preloadCrypt(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)

	tbl, err := s.NewTable(0, 18)
	if err != nil {
		return nil, err
	}
	if err := s.PinTemp(tbl.Value()); err != nil {
		return nil, err
	}
	funcs := []struct {
		name string
		fn   moelua.GoFunc1
	}{
		{"hashkey", lHashKey},
		{"randomkey", lRandomKey},
		{"desencode", lDESEncode},
		{"desdecode", lDESDecode},
		{"hexencode", lHexEncode},
		{"hexdecode", lHexDecode},
		{"hmac64", lHMAC64},
		{"hmac64_md5", lHMAC64MD5},
		{"dhexchange", lDHExchange},
		{"dhsecret", lDHSecret},
		{"base64encode", lBase64Encode},
		{"base64decode", lBase64Decode},
		{"sha1", lSHA1},
		{"hmac_sha1", lHMACSHA1},
		{"hmac_hash", lHMACHash},
		{"xor_str", lXorStr},
	}
	for _, entry := range funcs {
		fv, ferr := s.NewFunc1("crypt."+entry.name, entry.fn)
		if ferr != nil {
			return nil, ferr
		}
		if err := tbl.SetString(entry.name, fv); err != nil {
			return nil, err
		}
	}
	pad, err := s.NewTable(0, 2)
	if err != nil {
		return nil, err
	}
	if err := s.PinTemp(pad.Value()); err != nil {
		return nil, err
	}
	if err := pad.SetString("iso7816_4", moelua.Int(paddingISO7816_4)); err != nil {
		return nil, err
	}
	if err := pad.SetString("pkcs7", moelua.Int(paddingPKCS7)); err != nil {
		return nil, err
	}
	if err := tbl.SetString("padding", pad.Value()); err != nil {
		return nil, err
	}
	return []moelua.Value{tbl.Value()}, nil
}

func skynetHash(str string) [8]byte {
	var djb uint32 = 5381
	var js uint32 = 1315423911
	for i := 0; i < len(str); i++ {
		c := uint32(str[i])
		djb += (djb << 5) + c
		js ^= (js << 5) + c + (js >> 2)
	}
	var out [8]byte
	binary.LittleEndian.PutUint32(out[0:4], djb)
	binary.LittleEndian.PutUint32(out[4:8], js)
	return out
}

func lHashKey(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	str, err := s.CheckString(args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	h := skynetHash(str)
	return s.NewString(string(h[:]))
}

func lRandomKey(s *moelua.State, _ []moelua.Value) (moelua.Value, error) {
	var tmp [8]byte
	_, _ = rand.Read(tmp[:])
	var x byte
	for _, b := range tmp {
		x ^= b
	}
	if x == 0 {
		tmp[0] |= 1
	}
	return s.NewString(string(tmp[:]))
}

func lDESEncode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	key, err := s.CheckString(args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	if len(key) != 8 {
		return moelua.Nil(), fmt.Errorf("Invalid key size %d, need 8 bytes", len(key))
	}
	text, err := s.CheckString(args, 2)
	if err != nil {
		return moelua.Nil(), err
	}
	mode, err := s.OptInteger(args, 3, paddingISO7816_4)
	if err != nil {
		return moelua.Nil(), err
	}
	if mode < 0 || mode >= paddingCount {
		return moelua.Nil(), fmt.Errorf("Invalid padding mode %d", mode)
	}

	block, err := des.NewCipher([]byte(key))
	if err != nil {
		return moelua.Nil(), err
	}

	textBytes := []byte(text)
	chunkSz := (len(textBytes) + 8) &^ 7
	out := make([]byte, chunkSz)
	i := 0
	for ; i <= len(textBytes)-8; i += 8 {
		block.Encrypt(out[i:i+8], textBytes[i:i+8])
	}
	var tail [8]byte
	rem := len(textBytes) - i
	copy(tail[:], textBytes[i:])
	switch mode {
	case paddingISO7816_4:
		tail[rem] = 0x80
	case paddingPKCS7:
		pad := byte(8 - rem)
		for j := rem; j < 8; j++ {
			tail[j] = pad
		}
	}
	block.Encrypt(out[i:i+8], tail[:])
	return s.NewString(string(out))
}

func lDESDecode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	key, err := s.CheckString(args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	if len(key) != 8 {
		return moelua.Nil(), fmt.Errorf("Invalid key size %d, need 8 bytes", len(key))
	}
	text, err := s.CheckString(args, 2)
	if err != nil {
		return moelua.Nil(), err
	}
	if (len(text)&7) != 0 || len(text) == 0 {
		return moelua.Nil(), fmt.Errorf("Invalid des crypt text length %d", len(text))
	}
	mode, err := s.OptInteger(args, 3, paddingISO7816_4)
	if err != nil {
		return moelua.Nil(), err
	}
	if mode < 0 || mode >= paddingCount {
		return moelua.Nil(), fmt.Errorf("Invalid padding mode %d", mode)
	}

	block, err := des.NewCipher([]byte(key))
	if err != nil {
		return moelua.Nil(), err
	}

	in := []byte(text)
	out := make([]byte, len(in))
	for i := 0; i < len(in); i += 8 {
		block.Decrypt(out[i:i+8], in[i:i+8])
	}

	padding := 0
	switch mode {
	case paddingISO7816_4:
		p := 1
		for i := len(out) - 1; i >= len(out)-8; i-- {
			if out[i] == 0 {
				p++
			} else if out[i] == 0x80 {
				padding = p
				break
			} else {
				break
			}
		}
	case paddingPKCS7:
		p := int(out[len(out)-1])
		if p >= 1 && p <= 8 {
			ok := true
			for i := 1; i < p; i++ {
				if int(out[len(out)-1-i]) != p {
					ok = false
					break
				}
			}
			if ok {
				padding = p
			}
		}
	}
	if padding <= 0 || padding > 8 {
		return moelua.Nil(), errors.New("Invalid des crypt text")
	}
	return s.NewString(string(out[:len(out)-padding]))
}

func lHexEncode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	text, err := s.CheckString(args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	return s.NewString(hex.EncodeToString([]byte(text)))
}

func lHexDecode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	text, err := s.CheckString(args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	if len(text)&1 != 0 {
		return moelua.Nil(), fmt.Errorf("Invalid hex text size %d", len(text))
	}
	out, err := hex.DecodeString(text)
	if err != nil {
		return moelua.Nil(), errors.New("Invalid hex text")
	}
	return s.NewString(string(out))
}

// Skynet's raw MD5 compression round (without final addition) for hmac64 & hmac64_md5.
var md5K = [64]uint32{
	0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee,
	0xf57c0faf, 0x4787c62a, 0xa8304613, 0xfd469501,
	0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be,
	0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821,
	0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa,
	0xd62f105d, 0x02441453, 0xd8a1e681, 0xe7d3fbc8,
	0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
	0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a,
	0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c,
	0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70,
	0x289b7ec6, 0xeaa127fa, 0xd4ef3085, 0x04881d05,
	0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,
	0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039,
	0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
	0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1,
	0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391,
}

var md5R = [64]int{
	7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22,
	5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20,
	4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23,
	6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
}

func digestMD5Block(w [16]uint32) [4]uint32 {
	a := uint32(0x67452301)
	b := uint32(0xefcdab89)
	c := uint32(0x98badcfe)
	d := uint32(0x10325476)
	for i := 0; i < 64; i++ {
		var f, g uint32
		switch {
		case i < 16:
			f = (b & c) | ((^b) & d)
			g = uint32(i)
		case i < 32:
			f = (d & b) | ((^d) & c)
			g = uint32((5*i + 1) % 16)
		case i < 48:
			f = b ^ c ^ d
			g = uint32((3*i + 5) % 16)
		default:
			f = c ^ (b | (^d))
			g = uint32((7 * i) % 16)
		}
		tmp := d
		d = c
		c = b
		b = b + bits.RotateLeft32(a+f+md5K[i]+w[g], md5R[i])
		a = tmp
	}
	return [4]uint32{a, b, c, d}
}

func skynetHMAC64(x, y [2]uint32) [2]uint32 {
	var w [16]uint32
	for i := 0; i < 16; i += 4 {
		w[i] = x[1]
		w[i+1] = x[0]
		w[i+2] = y[1]
		w[i+3] = y[0]
	}
	r := digestMD5Block(w)
	return [2]uint32{r[2] ^ r[3], r[0] ^ r[1]}
}

func skynetHMAC64MD5(x, y [2]uint32) [2]uint32 {
	var w [16]uint32
	for i := 0; i < 12; i += 4 {
		w[i] = x[0]
		w[i+1] = x[1]
		w[i+2] = y[0]
		w[i+3] = y[1]
	}
	w[12] = 0x80
	w[13] = 0
	w[14] = 384
	w[15] = 0
	r := digestMD5Block(w)
	return [2]uint32{
		(r[0] + 0x67452301) ^ (r[2] + 0x98badcfe),
		(r[1] + 0xefcdab89) ^ (r[3] + 0x10325476),
	}
}

func readPair64(s *moelua.State, args []moelua.Value) ([2]uint32, [2]uint32, error) {
	sx, err := s.CheckString(args, 1)
	if err != nil {
		return [2]uint32{}, [2]uint32{}, err
	}
	if len(sx) != 8 {
		return [2]uint32{}, [2]uint32{}, errors.New("Invalid uint64 x")
	}
	sy, err := s.CheckString(args, 2)
	if err != nil {
		return [2]uint32{}, [2]uint32{}, err
	}
	if len(sy) != 8 {
		return [2]uint32{}, [2]uint32{}, errors.New("Invalid uint64 y")
	}
	x := [2]uint32{binary.LittleEndian.Uint32([]byte(sx[0:4])), binary.LittleEndian.Uint32([]byte(sx[4:8]))}
	y := [2]uint32{binary.LittleEndian.Uint32([]byte(sy[0:4])), binary.LittleEndian.Uint32([]byte(sy[4:8]))}
	return x, y, nil
}

func encodeQword(r [2]uint32) string {
	var out [8]byte
	binary.LittleEndian.PutUint32(out[0:4], r[0])
	binary.LittleEndian.PutUint32(out[4:8], r[1])
	return string(out[:])
}

func lHMAC64(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	x, y, err := readPair64(s, args)
	if err != nil {
		return moelua.Nil(), err
	}
	return s.NewString(encodeQword(skynetHMAC64(x, y)))
}

func lHMAC64MD5(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	x, y, err := readPair64(s, args)
	if err != nil {
		return moelua.Nil(), err
	}
	return s.NewString(encodeQword(skynetHMAC64MD5(x, y)))
}

func lHMACHash(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	ks, err := s.CheckString(args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	if len(ks) != 8 {
		return moelua.Nil(), errors.New("Invalid uint64 key")
	}
	text, err := s.CheckString(args, 2)
	if err != nil {
		return moelua.Nil(), err
	}
	key := [2]uint32{binary.LittleEndian.Uint32([]byte(ks[0:4])), binary.LittleEndian.Uint32([]byte(ks[4:8]))}
	h := skynetHash(text)
	htext := [2]uint32{binary.LittleEndian.Uint32(h[0:4]), binary.LittleEndian.Uint32(h[4:8])}
	return s.NewString(encodeQword(skynetHMAC64(htext, key)))
}

func mulModP(a, b uint64) uint64 {
	// Precondition: a < dhPrime && b < dhPrime, so hi < dhPrime always holds.
	hi, lo := bits.Mul64(a, b)
	return bits.Rem64(hi, lo, dhPrime)
}

func powModP(a, b uint64) uint64 {
	if a >= dhPrime {
		a %= dhPrime
	}
	res := uint64(1)
	base := a
	exp := b
	for exp > 0 {
		if exp&1 != 0 {
			res = mulModP(res, base)
		}
		exp >>= 1
		if exp > 0 {
			base = mulModP(base, base)
		}
	}
	return res
}

func encodeUint64(v uint64) string {
	var out [8]byte
	binary.LittleEndian.PutUint64(out[:], v)
	return string(out[:])
}

func lDHExchange(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	xs, err := s.CheckString(args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	if len(xs) != 8 {
		return moelua.Nil(), errors.New("Invalid dh uint64 key")
	}
	x := binary.LittleEndian.Uint64([]byte(xs))
	if x == 0 {
		return moelua.Nil(), errors.New("Can't be 0")
	}
	return s.NewString(encodeUint64(powModP(dhGen, x)))
}

func lDHSecret(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	xs, err := s.CheckString(args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	if len(xs) != 8 {
		return moelua.Nil(), errors.New("Invalid uint64 x")
	}
	ys, err := s.CheckString(args, 2)
	if err != nil {
		return moelua.Nil(), err
	}
	if len(ys) != 8 {
		return moelua.Nil(), errors.New("Invalid uint64 y")
	}
	x := binary.LittleEndian.Uint64([]byte(xs))
	y := binary.LittleEndian.Uint64([]byte(ys))
	if x == 0 || y == 0 {
		return moelua.Nil(), errors.New("Can't be 0")
	}
	return s.NewString(encodeUint64(powModP(x, y)))
}

func lBase64Encode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	text, err := s.CheckString(args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	return s.NewString(base64.StdEncoding.EncodeToString([]byte(text)))
}

func isB64Char(c byte) bool {
	return (c >= 'A' && c <= 'Z') ||
		(c >= 'a' && c <= 'z') ||
		(c >= '0' && c <= '9') ||
		c == '+' || c == '/' || c == '='
}

var strictStdB64 = base64.StdEncoding.Strict()

// lBase64Decode delegates bit decoding and unused-bit validation to stdlib
// base64.StdEncoding.Strict while preserving Skynet lua-crypt.c's exact
// 4-character grouping, non-alphabet skipping, and missing-padding tolerance.
func lBase64Decode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	text, err := s.CheckString(args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	sz := len(text)
	out := make([]byte, 0, (sz+3)/4*3)
	var grp [4]byte
	var dst [3]byte
	for i := 0; i < sz; {
		for j := 0; j < 4; {
			if i >= sz {
				grp[j] = '='
				i++
				j++
				continue
			}
			c := text[i]
			i++
			if !isB64Char(c) {
				continue
			}
			grp[j] = c
			j++
		}
		n, err := strictStdB64.Decode(dst[:], grp[:])
		if err != nil {
			return moelua.Nil(), errors.New("Invalid base64 text")
		}
		out = append(out, dst[:n]...)
	}
	return s.NewString(string(out))
}

func lSHA1(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	text, err := s.CheckString(args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	sum := sha1.Sum([]byte(text))
	return s.NewString(string(sum[:]))
}

func lHMACSHA1(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	key, err := s.CheckString(args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	text, err := s.CheckString(args, 2)
	if err != nil {
		return moelua.Nil(), err
	}
	mac := hmac.New(sha1.New, []byte(key))
	_, _ = mac.Write([]byte(text))
	return s.NewString(string(mac.Sum(nil)))
}

func lXorStr(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	s1, err := s.CheckString(args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	s2, err := s.CheckString(args, 2)
	if err != nil {
		return moelua.Nil(), err
	}
	if len(s2) == 0 {
		return moelua.Nil(), errors.New("Can't xor empty string")
	}
	out := make([]byte, len(s1))
	for i := 0; i < len(s1); i++ {
		out[i] = s1[i] ^ s2[i%len(s2)]
	}
	return s.NewString(string(out))
}

// ---------- md5.core ----------

func preloadMD5Core(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	mark := s.PinTempMark()
	defer s.UnpinTemp(mark)

	tbl, err := s.NewTable(0, 8)
	if err != nil {
		return nil, err
	}
	if err := s.PinTemp(tbl.Value()); err != nil {
		return nil, err
	}
	setFn := func(name string, fn moelua.GoFunc1) error {
		fv, ferr := s.NewFunc1("md5."+name, fn)
		if ferr != nil {
			return ferr
		}
		return tbl.SetString(name, fv)
	}
	if err := setFn("sum", func(st *moelua.State, args []moelua.Value) (moelua.Value, error) {
		msg, err := st.CheckString(args, 1)
		if err != nil {
			return moelua.Nil(), err
		}
		sum := md5.Sum([]byte(msg))
		return st.NewString(string(sum[:]))
	}); err != nil {
		return nil, err
	}
	if err := setFn("exor", func(st *moelua.State, args []moelua.Value) (moelua.Value, error) {
		s1, err := st.CheckString(args, 1)
		if err != nil {
			return moelua.Nil(), err
		}
		s2, err := st.CheckString(args, 2)
		if err != nil {
			return moelua.Nil(), err
		}
		if len(s1) != len(s2) {
			return moelua.Nil(), errors.New("bad argument #2 to 'exor' (lengths must be equal)")
		}
		out := make([]byte, len(s1))
		for i := range out {
			out[i] = s1[i] ^ s2[i]
		}
		return st.NewString(string(out))
	}); err != nil {
		return nil, err
	}
	if err := setFn("crypt", lMD5Crypt); err != nil {
		return nil, err
	}
	if err := setFn("decrypt", lMD5Decrypt); err != nil {
		return nil, err
	}
	for _, meta := range []struct{ k, v string }{
		{"_COPYRIGHT", "Copyright (C) 2003-2013 PUC-Rio"},
		{"_DESCRIPTION", "Basic cryptographic facilities"},
		{"_VERSION", "MD5 1.2"},
	} {
		sv, serr := s.NewString(meta.v)
		if serr != nil {
			return nil, serr
		}
		if err := tbl.SetString(meta.k, sv); err != nil {
			return nil, err
		}
	}
	return []moelua.Value{tbl.Value()}, nil
}

func lMD5Crypt(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	msg, err := s.CheckString(args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	key, err := s.CheckString(args, 2)
	if err != nil {
		return moelua.Nil(), err
	}
	if len(key) > 256 {
		return moelua.Nil(), errors.New("key too long (> 256)")
	}
	var seed []byte
	if len(args) >= 3 && !args[2].IsNil() {
		ss, err := s.CheckString(args, 3)
		if err != nil {
			return moelua.Nil(), err
		}
		seed = []byte(ss)
	} else {
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], uint64(time.Now().Unix()))
		seed = tmp[:]
	}
	if len(seed) > 16 {
		return moelua.Nil(), errors.New("seed too long (> 16)")
	}
	block := make([]byte, 16+len(key))
	copy(block[:len(seed)], seed)
	copy(block[16:], key)

	out := make([]byte, 0, 1+len(seed)+len(msg))
	out = append(out, byte(len(seed)))
	out = append(out, seed...)
	for pos := 0; pos < len(msg); {
		code := md5.Sum(block)
		n := min(16, len(msg)-pos)
		for i := 0; i < n; i++ {
			code[i] ^= msg[pos+i]
		}
		out = append(out, code[:n]...)
		copy(block[:n], code[:n])
		pos += n
	}
	return s.NewString(string(out))
}

func lMD5Decrypt(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	ct, err := s.CheckString(args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	key, err := s.CheckString(args, 2)
	if err != nil {
		return moelua.Nil(), err
	}
	if len(key) > 256 {
		return moelua.Nil(), errors.New("key too long (> 256)")
	}
	if len(ct) < 1 {
		return moelua.Nil(), errors.New("invalid cyphered string")
	}
	lseed := int(ct[0])
	if lseed > 16 || len(ct) < lseed+1 {
		return moelua.Nil(), errors.New("invalid cyphered string")
	}
	seed := ct[1 : 1+lseed]
	body := ct[1+lseed:]

	block := make([]byte, 16+len(key))
	copy(block[:lseed], seed)
	copy(block[16:], key)

	out := make([]byte, 0, len(body))
	for pos := 0; pos < len(body); {
		code := md5.Sum(block)
		n := min(16, len(body)-pos)
		for i := 0; i < n; i++ {
			code[i] ^= body[pos+i]
		}
		out = append(out, code[:n]...)
		copy(block[:n], body[pos:pos+n])
		pos += n
	}
	return s.NewString(string(out))
}
