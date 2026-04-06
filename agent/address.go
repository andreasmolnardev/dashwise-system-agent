package agent

import "strings"

// GetAddress normalizes a listen address or port string.
func GetAddress(addr string) string {
	if addr == "" {
		return ":45876"
	}
	if strings.HasPrefix(addr, "/") {
		return addr
	}
	if !strings.Contains(addr, ":") {
		return ":" + addr
	}
	return addr
}
