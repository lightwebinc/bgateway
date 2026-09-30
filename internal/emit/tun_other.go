//go:build !linux

package emit

import "errors"

// TUN is only built on Linux.
type TUN struct{}

// OpenTUN fails off Linux.
func OpenTUN(string) (*TUN, error) { return nil, errors.New("emit: TUN is Linux only") }

// Name is empty off Linux.
func (*TUN) Name() string { return "" }

// Emit fails off Linux.
func (*TUN) Emit([]byte) error { return errors.New("emit: TUN is Linux only") }

// Read fails off Linux.
func (*TUN) Read([]byte) (int, error) { return 0, errors.New("emit: TUN is Linux only") }

// Close does nothing.
func (*TUN) Close() error { return nil }
