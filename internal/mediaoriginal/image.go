// Package mediaoriginal inspects bounded original image bytes without
// rewriting, staging or exporting them. It is not a source authority.
package mediaoriginal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"image"
	"image/jpeg"
	"image/png"
)

var ErrImage = errors.New("bounded static image is invalid")

type ImageLimitsV1 struct {
	MaxBytes, MaxSide, MaxPixels, MaxScratchBytes int
}

// InspectImageV1 checks an exact static PNG/JPEG, metadata before decoding,
// and bounded decoder resources. Scratch is a local decoder budget, not an
// attestation of native/provider image memory or token accounting.
func InspectImageV1(mediaType string, body []byte, limits ImageLimitsV1) (int, int, error) {
	if limits.MaxBytes <= 0 || limits.MaxBytes > 1<<20 || limits.MaxSide <= 0 ||
		limits.MaxPixels <= 0 || limits.MaxPixels > 4_000_000 || limits.MaxScratchBytes <= 0 ||
		limits.MaxScratchBytes > 96<<20 || len(body) == 0 || len(body) > limits.MaxBytes {
		return 0, 0, ErrImage
	}
	var config image.Config
	var err error
	switch mediaType {
	case "image/png":
		if !validPNGStructure(body) {
			return 0, 0, ErrImage
		}
		config, err = png.DecodeConfig(bytes.NewReader(body))
	case "image/jpeg":
		if !validJPEGStructure(body) {
			return 0, 0, ErrImage
		}
		config, err = jpeg.DecodeConfig(bytes.NewReader(body))
	default:
		return 0, 0, ErrImage
	}
	if err != nil || config.Width <= 0 || config.Height <= 0 || config.Width > limits.MaxSide ||
		config.Height > limits.MaxSide || config.Width > limits.MaxPixels/config.Height {
		return 0, 0, ErrImage
	}
	pixels := config.Width * config.Height
	// Bounded original decoder, coefficient/filter scratch and body overlap.
	if pixels*16+config.Width*64+len(body)*3 > limits.MaxScratchBytes {
		return 0, 0, ErrImage
	}
	var decoded image.Image
	if mediaType == "image/png" {
		decoded, err = png.Decode(bytes.NewReader(body))
	} else {
		decoded, err = jpeg.Decode(bytes.NewReader(body))
	}
	if err != nil || decoded.Bounds().Dx() != config.Width || decoded.Bounds().Dy() != config.Height {
		return 0, 0, ErrImage
	}
	return config.Width, config.Height, nil
}

func validPNGStructure(body []byte) bool {
	if len(body) < 8 || !bytes.Equal(body[:8], []byte{137, 80, 78, 71, 13, 10, 26, 10}) {
		return false
	}
	first := true
	for offset := 8; offset < len(body); {
		if len(body)-offset < 12 {
			return false
		}
		n := uint64(binary.BigEndian.Uint32(body[offset : offset+4]))
		if n > uint64(len(body)-offset-12) {
			return false
		}
		end := offset + 8 + int(n)
		kind := string(body[offset+4 : offset+8])
		if crc32.ChecksumIEEE(body[offset+4:end]) != binary.BigEndian.Uint32(body[end:end+4]) {
			return false
		}
		if first && kind != "IHDR" {
			return false
		}
		first = false
		if kind == "acTL" || kind == "fcTL" || kind == "fdAT" {
			return false
		}
		if body[offset+4]&0x20 == 0 && kind != "IHDR" && kind != "PLTE" && kind != "IDAT" && kind != "IEND" {
			return false
		}
		if kind == "IEND" {
			return n == 0 && end+4 == len(body)
		}
		offset = end + 4
	}
	return false
}

// Parse the complete marker/entropy stream, forbidding multiple images, MPO
// and bytes after EOI. Full Decode below additionally checks codec semantics.
func validJPEGStructure(body []byte) bool {
	if len(body) < 4 || body[0] != 0xff || body[1] != 0xd8 {
		return false
	}
	for i := 2; i < len(body); {
		if body[i] != 0xff {
			return false
		}
		for i < len(body) && body[i] == 0xff {
			i++
		}
		if i >= len(body) {
			return false
		}
		marker := body[i]
		i++
		if marker == 0xd9 {
			return i == len(body)
		}
		if marker == 0xd8 || marker == 0 || marker >= 0xd0 && marker <= 0xd7 {
			return false
		}
		if i+2 > len(body) {
			return false
		}
		n := int(binary.BigEndian.Uint16(body[i : i+2]))
		if n < 2 || n > len(body)-i {
			return false
		}
		if marker == 0xe2 && n >= 6 && string(body[i+2:i+6]) == "MPF\x00" {
			return false
		}
		i += n
		if marker != 0xda {
			continue
		}
		for i < len(body) {
			if body[i] != 0xff {
				i++
				continue
			}
			start := i
			for i < len(body) && body[i] == 0xff {
				i++
			}
			if i >= len(body) {
				return false
			}
			if body[i] == 0 || body[i] >= 0xd0 && body[i] <= 0xd7 {
				i++
				continue
			}
			i = start
			break
		}
	}
	return false
}
