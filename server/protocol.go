package server

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

var (
	ErrEmptyCommand   = errors.New("empty command")
	ErrInvalidRESP    = errors.New("invalid RESP protocol frame")
	ErrPayloadTooLong = errors.New("payload exceeds maximum allowed limit")
)

const MaxCommandPayload = 512 * 1024 * 1024 // 512MB safety limit

// Command represents a parsed command with binary-safe arguments.
type Command struct {
	Args [][]byte
	IsRESP bool
}

// Name returns the uppercase command name.
func (c *Command) Name() string {
	if len(c.Args) == 0 {
		return ""
	}
	return strings.ToUpper(string(c.Args[0]))
}

// ReadCommand parses a command from a buffered reader, transparently handling both RESP and inline text protocols.
func ReadCommand(r *bufio.Reader) (*Command, error) {
	// Peek the first byte to detect RESP vs Inline Text
	firstByte, err := r.ReadByte()
	if err != nil {
		return nil, err
	}

	if firstByte == '*' {
		// RESP Array format: *<numArgs>\r\n$<arg1Len>\r\n<arg1>\r\n...
		return readRESPArray(r)
	}

	// Inline text format
	if err := r.UnreadByte(); err != nil {
		return nil, err
	}
	return readInlineCommand(r)
}

func readRESPArray(r *bufio.Reader) (*Command, error) {
	line, err := readLineCRLF(r)
	if err != nil {
		return nil, err
	}

	numArgs, err := strconv.Atoi(string(line))
	if err != nil || numArgs < 0 {
		return nil, ErrInvalidRESP
	}

	if numArgs == 0 {
		return &Command{Args: nil, IsRESP: true}, nil
	}

	args := make([][]byte, numArgs)
	for i := 0; i < numArgs; i++ {
		prefix, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		if prefix != '$' {
			return nil, ErrInvalidRESP
		}

		lenLine, err := readLineCRLF(r)
		if err != nil {
			return nil, err
		}

		argLen, err := strconv.Atoi(string(lenLine))
		if err != nil || argLen < -1 || argLen > MaxCommandPayload {
			return nil, ErrInvalidRESP
		}

		if argLen == -1 {
			args[i] = nil
			continue
		}

		argBytes := make([]byte, argLen)
		if _, err := io.ReadFull(r, argBytes); err != nil {
			return nil, err
		}

		// Consume trailing \r\n
		crlf := make([]byte, 2)
		if _, err := io.ReadFull(r, crlf); err != nil || crlf[0] != '\r' || crlf[1] != '\n' {
			return nil, ErrInvalidRESP
		}

		args[i] = argBytes
	}

	return &Command{Args: args, IsRESP: true}, nil
}

func readInlineCommand(r *bufio.Reader) (*Command, error) {
	line, err := readLineCRLF(r)
	if err != nil {
		return nil, err
	}

	if len(line) == 0 {
		return nil, ErrEmptyCommand
	}

	// Parse arguments supporting quoted strings
	args := parseCommandLine(string(line))
	if len(args) == 0 {
		return nil, ErrEmptyCommand
	}

	byteArgs := make([][]byte, len(args))
	for i, a := range args {
		byteArgs[i] = []byte(a)
	}

	return &Command{Args: byteArgs, IsRESP: false}, nil
}

func readLineCRLF(r *bufio.Reader) ([]byte, error) {
	var line []byte
	for {
		chunk, isPrefix, err := r.ReadLine()
		if err != nil {
			return nil, err
		}
		line = append(line, chunk...)
		if !isPrefix {
			break
		}
		if len(line) > MaxCommandPayload {
			return nil, ErrPayloadTooLong
		}
	}
	return bytes.TrimRight(line, "\r\n"), nil
}

// parseCommandLine tokenizes a command string handling single and double quotes.
func parseCommandLine(input string) []string {
	var args []string
	var current strings.Builder
	inQuote := false
	quoteChar := byte(0)
	escaped := false

	for i := 0; i < len(input); i++ {
		ch := input[i]

		if escaped {
			current.WriteByte(ch)
			escaped = false
			continue
		}

		if ch == '\\' {
			escaped = true
			continue
		}

		if inQuote {
			if ch == quoteChar {
				inQuote = false
			} else {
				current.WriteByte(ch)
			}
			continue
		}

		if ch == '"' || ch == '\'' {
			inQuote = true
			quoteChar = ch
			continue
		}

		if ch == ' ' || ch == '\t' {
			if current.Len() > 0 {
				args = append(args, current.String())
				current.Reset()
			}
			continue
		}

		current.WriteByte(ch)
	}

	if current.Len() > 0 {
		args = append(args, current.String())
	}

	return args
}

// RESP Serializer Helper Functions
func WriteSimpleString(w io.Writer, s string) error {
	_, err := fmt.Fprintf(w, "+%s\r\n", s)
	return err
}

func WriteError(w io.Writer, msg string) error {
	_, err := fmt.Fprintf(w, "-ERR %s\r\n", msg)
	return err
}

func WriteInteger(w io.Writer, n int64) error {
	_, err := fmt.Fprintf(w, ":%d\r\n", n)
	return err
}

func WriteBulkBytes(w io.Writer, b []byte) error {
	if b == nil {
		_, err := w.Write([]byte("$-1\r\n"))
		return err
	}
	header := fmt.Sprintf("$%d\r\n", len(b))
	if _, err := w.Write([]byte(header)); err != nil {
		return err
	}
	if _, err := w.Write(b); err != nil {
		return err
	}
	_, err := w.Write([]byte("\r\n"))
	return err
}

func WriteBulkString(w io.Writer, s string) error {
	return WriteBulkBytes(w, []byte(s))
}

func WriteArray(w io.Writer, items [][]byte) error {
	header := fmt.Sprintf("*%d\r\n", len(items))
	if _, err := w.Write([]byte(header)); err != nil {
		return err
	}
	for _, item := range items {
		if err := WriteBulkBytes(w, item); err != nil {
			return err
		}
	}
	return nil
}
