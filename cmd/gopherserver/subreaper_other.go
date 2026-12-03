//go:build !linux

package main

// becomeSubreaper does nothing here: orphaned game processes go to init,
// which reaps them.
func becomeSubreaper() {}
