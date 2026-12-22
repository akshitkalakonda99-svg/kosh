# `proto/ledger/v1/ledger.proto`

The schema of the Day 1 ledger service.

## Lines 1–6

```protobuf
syntax = "proto3";

package ledger.v1;

option go_package = "github.com/akshitkalakonda99-svg/kosh/gen/ledger/v1;ledgerv1";

```

Header: protobuf 3, package name, Go output path.

## Lines 7–16

```protobuf
// All money is int64 paise (1 rupee = 100 paise). Never floats.
// Every write carries an idempotency_key: replaying the same key with the same
// request returns the original result and never applies twice.
service Ledger {
  rpc CreateAccount(CreateAccountRequest) returns (CreateAccountResponse);
  rpc Deposit(DepositRequest) returns (DepositResponse);
  rpc Transfer(TransferRequest) returns (TransferResponse);
  rpc GetBalance(GetBalanceRequest) returns (GetBalanceResponse);
  rpc CheckInvariants(CheckInvariantsRequest) returns (CheckInvariantsResponse);
}
```

The five remote procedures.

## Lines 17–32

```protobuf

message CreateAccountRequest {
  string idempotency_key = 1;
  string account_id = 2;
}
message CreateAccountResponse {}

// Deposit mints money into an account (the only way money enters the system).
message DepositRequest {
  string idempotency_key = 1;
  string account_id = 2;
  int64 amount_paise = 3;
}
message DepositResponse {
  int64 balance_paise = 1;
}
```

Messages for creating an account and depositing. Every write carries an `idempotency_key`; money is `int64` paise.

## Lines 33–59

```protobuf

message TransferRequest {
  string idempotency_key = 1;
  string from_account = 2;
  string to_account = 3;
  int64 amount_paise = 4;
}
message TransferResponse {
  int64 from_balance_paise = 1;
  int64 to_balance_paise = 2;
}

message GetBalanceRequest {
  string account_id = 1;
}
message GetBalanceResponse {
  int64 balance_paise = 1;
}

message CheckInvariantsRequest {}
message CheckInvariantsResponse {
  bool ok = 1;
  string detail = 2;
  int64 total_paise = 3;
  int64 minted_paise = 4;
  int64 accounts = 5;
}
```

Messages for transfer, balance and the invariant check. An empty message `{}` means "no data".
