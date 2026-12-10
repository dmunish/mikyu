//go:build !windows && !linux && !darwin

package main

// readUsage reports zeros where no reader exists.
func readUsage() usage { return usage{} }
