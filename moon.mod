// Learn more about moon.mod configuration:
// https://docs.moonbitlang.com/en/latest/toolchain/moon/module.html
//
// To add a dependency, run this command in your terminal:
//   moon add moonbitlang/x
//
// Or manually declare it in `import`, for example:
// import {
//   "moonbitlang/x@0.4.6",
// }

name = "NotYourD3/moon-nacos-client"

version = "0.1.3"

readme = "README.mbt.md"

repository = "https://github.com/NotYourD3/moon-nacos-client"

license = "Apache-2.0"

keywords = [
  "nacos",
  "service-discovery",
  "config-center",
  "microservices",
  "client",
  "grpc",
]

preferred_target = "native"

description = "A MoonBit client SDK for Nacos 2.x: configuration centre and service discovery over a gRPC long connection."

import {
  "moonbitstack/moonrpc@0.21.2",
  "moonbitlang/async@0.22.5",
}
