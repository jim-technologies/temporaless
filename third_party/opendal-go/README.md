# OpenDAL Go binding

This copy of Apache OpenDAL Go v0.1.16 supplies the operator type used by
Temporaless. Import
`github.com/jim-technologies/temporaless/third_party/opendal-go` and use the
pinned Apache filesystem or S3 companion module for its native library.
[Upstream source](https://github.com/apache/opendal/tree/1e0fc73190afb7e221c7badda7ef43fe40592940/bindings/go)

`metadata.go` uses register-sized return buffers for the two scalar metadata
calls, then decodes the low byte. `lister.go` recognizes wrapped OpenDAL
errors. Both fixes work with the pinned native ABI.

Update the Go binding and companion libraries together when compatible
builds of the new ABI are available.
