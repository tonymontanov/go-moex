//go:build !linux

package main

// Без безопасного открытия относительно каталога доступна только целая линия.
func replayCurrent(_ string, proofs []string) bool { return len(proofs) == 0 }
