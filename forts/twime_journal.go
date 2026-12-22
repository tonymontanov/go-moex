package forts

import (
	"bufio"
	"bytes"
	"errors"
	"io"
)

// ReadTWIMEJournalPrefix visits complete certification lines in file
// order, without the newline. A nil visitor only checks framing.
// It returns the byte offset after the last
// accepted line and io.ErrUnexpectedEOF for an unterminated tail. The
// original file is never modified. The framing check cannot establish
// completeness after a crash, validate fields or authorize a retry.
func ReadTWIMEJournalPrefix(r io.Reader, visit func(string) error) (int64, error) {
	var offset int64
	in := bufio.NewReaderSize(r, 4096)
	for {
		line, err := in.ReadSlice('\n')
		if err == io.EOF {
			if len(line) != 0 {
				return offset, io.ErrUnexpectedEOF
			}
			return offset, nil
		}
		if err != nil {
			return offset, err
		}
		if !bytes.HasSuffix(line, []byte(")\n")) || bytes.Index(line, []byte(" (blockLength=")) <= 0 {
			return offset, errors.New("forts: malformed TWIME journal line")
		}
		if visit != nil {
			if err := visit(string(line[:len(line)-1])); err != nil {
				return offset, err
			}
		}
		offset += int64(len(line))
	}
}
