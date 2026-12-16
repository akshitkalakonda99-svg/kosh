package replica

import (
	"fmt"
	"strings"
)

// ParsePeers parses "n0=host:port,n1=host:port" into a map and the ids in the
// order they were written.
func ParsePeers(s string) (map[string]string, []string, error) {
	m := map[string]string{}
	var ids []string
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, addr, ok := strings.Cut(part, "=")
		if !ok || id == "" || addr == "" {
			return nil, nil, fmt.Errorf("bad peer %q, want id=host:port", part)
		}
		if _, dup := m[id]; dup {
			return nil, nil, fmt.Errorf("duplicate peer id %q", id)
		}
		m[id] = addr
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return nil, nil, fmt.Errorf("no peers given")
	}
	return m, ids, nil
}
