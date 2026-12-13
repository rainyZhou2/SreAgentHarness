//go:build production || dev

package main

// #cgo LDFLAGS: -framework UniformTypeIdentifiers
import "C"
