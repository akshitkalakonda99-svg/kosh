# `internal/raftshard/json.go`

A one-function file.

## Lines 1–5

```go
package raftshard

import "encoding/json"

func jsonMarshal(v any) ([]byte, error) { return json.Marshal(v) }
```

`jsonMarshal` turns a value into JSON bytes using the standard library. `any` means any type.
