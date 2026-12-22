# `examples/basics/main.go`

A Go warm-up program, not used by Kosh.

## Lines 1–8

```go
// Go basics tour. Run with: go run ./examples/basics
package main

import (
	"errors"
	"fmt"
)

```

Comment, `package main`, imports.

## Lines 9–17

```go
// Paise is money as a whole number. Rs 1 = 100 paise.
// We never use float for money because 0.1 + 0.2 != 0.3 in floating point.
type Paise int64

// Account is a struct: a bundle of named fields.
type Account struct {
	ID      string
	Balance Paise
}
```

`type Paise int64`: a named number type for money. `Account` is a struct.

## Lines 18–31

```go

// Debit is a method on *Account. The * means it changes the real account, not a copy.
// Go functions return errors as normal values; the caller must check them.
func (a *Account) Debit(amount Paise) error {
	if amount <= 0 {
		return errors.New("amount must be positive")
	}
	if a.Balance < amount {
		return fmt.Errorf("insufficient funds: have %d, need %d", a.Balance, amount)
	}
	a.Balance -= amount
	return nil
}

```

`Debit` has a **pointer receiver** `(a *Account)`, so it changes the real account. It returns an `error` for a bad amount or insufficient funds, and `nil` for success.

## Lines 32–42

```go
func main() {
	alice := &Account{ID: "alice", Balance: 10000} // Rs 100.00
	if err := alice.Debit(4000); err != nil {
		fmt.Println("error:", err)
	}
	fmt.Println("alice has", alice.Balance, "paise")

	if err := alice.Debit(999999); err != nil {
		fmt.Println("error:", err) // expected: insufficient funds
	}

```

`:=` declares and assigns. Make an account, debit it, print; then try to overdraw and print the error.

## Lines 43–50

```go
	// A map is a lookup table; a slice is a growable list.
	balances := map[string]Paise{"alice": alice.Balance, "bob": 0}
	names := []string{}
	for name := range balances {
		names = append(names, name)
	}
	fmt.Println("accounts:", len(names))
}
```

A map and a slice. `append` grows the slice; map iteration order is random in Go. `len` counts.
