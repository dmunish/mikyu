//go:build !windows && !linux && !darwin

package main

// freeBytes is unknown where no reader exists.
func freeBytes(string) int64 { return -1 }
