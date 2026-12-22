# `internal/replica/flags.go`

Parses the command-line form of a member list.

## Lines 1–7

```go
package replica

import (
	"fmt"
	"strings"
)

```

Imports.

## Lines 8–32

```go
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
```

`ParsePeers("n0=host:1,n1=host:2")` returns a map and the ids in written order (Go maps have no order, so the order is kept separately). Split on commas, trim spaces, skip empties, `strings.Cut` at the first `=`, reject malformed or duplicate entries, and require at least one. The function returns three values.
