//go:build !unix

package main

// Номер inode для допуска по публичной записи поддерживается на Unix.
func frameVersion(string) string { return "" }
