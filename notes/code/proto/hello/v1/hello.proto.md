# `proto/hello/v1/hello.proto`

**Protocol Buffers** schema: a language-neutral description of messages and services, from which Go code is generated.

## Lines 1–8

```protobuf
// A .proto file is the "menu" of a gRPC service: it lists what you can ask for
// and the exact shape of each request and reply. Code is generated from it.
syntax = "proto3";

package hello.v1;

option go_package = "github.com/akshitkalakonda99-svg/kosh/gen/hello/v1;hellov1";

```

Comment; `syntax` picks protobuf version 3; `package` namespaces the names; `go_package` says where the generated Go goes.

## Lines 9–14

```protobuf
// Greeter is a service: a named group of remote functions.
service Greeter {
  // SayHello is one remote function. The client sends a name, the server replies with a greeting.
  rpc SayHello(SayHelloRequest) returns (SayHelloResponse);
}

```

A service with one remote procedure.

## Lines 15–21

```protobuf
message SayHelloRequest {
  string name = 1; // the number 1 is a field id used on the wire; never reuse or change it
}

message SayHelloResponse {
  string greeting = 1;
}
```

Messages. The `= 1` is the field's **number**, which is what travels on the wire instead of the name; changing it breaks compatibility.
