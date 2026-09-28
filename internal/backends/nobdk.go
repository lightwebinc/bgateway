//go:build !(bdk && cgo)

package backends

const bdkAvailable = false

func installBDK() {}
