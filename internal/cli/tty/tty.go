// Package tty asks a person at a terminal, without showing a password. mftiko and mftiko-user share it.
package tty

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

const maxLine = 64 << 10

// Prompt asks for one line: it prints label when in is a terminal, and turns the echo off meanwhile when hidden. It reads
// no further than the line, so the next Prompt gets the next one. The end of the input is an empty line.
func Prompt(in io.Reader, out io.Writer, label string, hidden bool) (string, error) {
	if IsTerminal(in) {
		fmt.Fprint(out, label)
		if hidden {
			restore, err := WithoutEcho(in.(*os.File))
			if err != nil {
				return "", err
			}
			defer func() {
				restore()
				fmt.Fprintln(out)
			}()
		}
	}
	var line []byte
	one := make([]byte, 1)
	for {
		n, err := in.Read(one)
		if n == 1 {
			if one[0] == '\n' {
				return strings.TrimSuffix(string(line), "\r"), nil
			}
			if line = append(line, one[0]); len(line) > maxLine {
				return "", errors.New("the line is too long")
			}
			continue
		}
		if errors.Is(err, io.EOF) {
			return string(line), nil
		}
		if err != nil {
			return "", err
		}
	}
}
