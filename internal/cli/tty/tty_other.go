//go:build !linux && !darwin

package tty

import (
	"errors"
	"io"
	"os"
)

func IsTerminal(io.Reader) bool { return false }

func WithoutEcho(*os.File) (func(), error) {
	return func() {}, errors.New("not a terminal")
}
