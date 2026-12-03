package compactioncontext

import (
	"encoding/base64"
	"strconv"
	"unicode/utf8"

	"gitcode.com/urandon/sessionless/internal/configuredinference"
)

type mediaWireMessage struct {
	message     configuredinference.MessageV1
	first, last int
}

type mediaWirePlan struct {
	messages []mediaWireMessage
	tools    []configuredinference.ToolV1
	items    []managedOriginalBody
	output   uint64
}

// The same renderer makes the exact counting pass and the write pass. The
// counting pass never allocates the outgoing body or expands inline base64.
type mediaWireWriter struct {
	output            []byte
	pos, limit        int
	encodedImageBytes int
	err               bool
}

func (w *mediaWireWriter) room(n int) bool {
	if w.err || n < 0 || n > w.limit-w.pos {
		w.err = true
		return false
	}
	return true
}
func (w *mediaWireWriter) raw(s string) {
	if w.room(len(s)) {
		if w.output != nil {
			copy(w.output[w.pos:], s)
		}
		w.pos += len(s)
	}
}
func (w *mediaWireWriter) rawBytes(s []byte) {
	if w.room(len(s)) {
		if w.output != nil {
			copy(w.output[w.pos:], s)
		}
		w.pos += len(s)
	}
}
func (w *mediaWireWriter) image(s []byte) {
	n := base64.StdEncoding.EncodedLen(len(s))
	if w.room(n) {
		if w.output != nil {
			base64.StdEncoding.Encode(w.output[w.pos:w.pos+n], s)
		}
		w.pos += n
		w.encodedImageBytes += n
	}
}
func (w *mediaWireWriter) quote(s string) {
	w.raw("\"")
	emitMediaEscapedJSON(w.raw, s)
	w.raw("\"")
}

func (w *mediaWireWriter) file(name string, body []byte) {
	// The provider sees one untrusted file-data string. Its decoded value
	// is a closed JSON object, not native system instructions or a URL.
	w.raw("\"")
	put := func(s string) { emitMediaEscapedJSON(w.raw, s) }
	put("{\"name\":\"")
	emitMediaEscapedJSON(put, name)
	put("\",\"text\":\"")
	emitMediaEscapedJSON(put, string(body))
	put("\"}")
	w.raw("\"")
}

// emitMediaEscapedJSON emits an already validated UTF-8 string using regular
// JSON escaping. Escape HTML-sensitive characters and line separators too;
// the output is deterministic and safe to embed as nested string data.
func emitMediaEscapedJSON(put func(string), value string) {
	const hex = "0123456789abcdef"
	start := 0
	for i, r := range value {
		var replacement string
		switch r {
		case '"':
			replacement = "\\\""
		case '\\':
			replacement = "\\\\"
		case '\b':
			replacement = "\\b"
		case '\f':
			replacement = "\\f"
		case '\n':
			replacement = "\\n"
		case '\r':
			replacement = "\\r"
		case '\t':
			replacement = "\\t"
		default:
			if r < 0x20 || r == '<' || r == '>' || r == '&' || r == '\u2028' || r == '\u2029' {
				v := [6]byte{'\\', 'u', hex[r>>12&15], hex[r>>8&15], hex[r>>4&15], hex[r&15]}
				replacement = string(v[:])
			}
		}
		if replacement != "" {
			put(value[start:i])
			put(replacement)
			start = i + utf8.RuneLen(r)
		}
	}
	put(value[start:])
}

func emitMediaFixtureWire(w *mediaWireWriter, plan mediaWirePlan) {
	w.raw("{\"model\":")
	w.quote(managedMediaFixtureModel)
	w.raw(",\"stream\":false,\"n\":1,\"max_tokens\":")
	w.raw(strconv.FormatUint(plan.output, 10))
	w.raw(",\"messages\":[")
	for i, item := range plan.messages {
		if i > 0 {
			w.raw(",")
		}
		m := item.message
		w.raw("{\"role\":")
		w.quote(string(m.Role))
		w.raw(",\"content\":")
		switch {
		case m.Role == configuredinference.RoleUserV1:
			w.raw("[{\"type\":\"text\",\"text\":")
			w.quote(m.Text)
			w.raw("}")
			for _, attachment := range plan.items[item.first:item.last] {
				mediaType := attachment.source.Artifact.MediaType
				if mediaType == "text/plain" {
					w.raw(",{\"type\":\"text\",\"text\":")
					w.file(attachment.source.Artifact.Name, attachment.body)
					w.raw("}")
				} else {
					w.raw(",{\"type\":\"image_url\",\"image_url\":{\"url\":\"data:")
					w.raw(mediaType)
					w.raw(";base64,")
					w.image(attachment.body)
					w.raw("\",\"detail\":\"high\"}}")
				}
			}
			w.raw("]")
		case m.Call != nil:
			w.raw("null,\"tool_calls\":[{\"id\":")
			w.quote(m.Call.ID)
			w.raw(",\"type\":\"function\",\"function\":{\"name\":")
			w.quote(m.Call.Name)
			w.raw(",\"arguments\":")
			w.quote(string(m.Call.Arguments))
			w.raw("}}]")
		default:
			w.quote(m.Text)
			if m.Role == configuredinference.RoleToolV1 {
				w.raw(",\"tool_call_id\":")
				w.quote(m.ToolCallID)
			}
		}
		w.raw("}")
		if w.err {
			return
		}
	}
	w.raw("]")
	if len(plan.tools) != 0 {
		w.raw(",\"tools\":[")
		for i, tool := range plan.tools {
			if i > 0 {
				w.raw(",")
			}
			w.raw("{\"type\":\"function\",\"function\":{\"name\":")
			w.quote(tool.Name)
			w.raw(",\"description\":")
			w.quote(tool.Description)
			w.raw(",\"parameters\":")
			w.rawBytes(tool.Parameters)
			w.raw("}}")
		}
		w.raw("]")
	}
	w.raw("}")
}
