# OpenDAL Go binding

Apache OpenDAL Go v0.1.16, upstream commit
[`1e0fc73190afb7e221c7badda7ef43fe40592940`](https://github.com/apache/opendal/tree/1e0fc73190afb7e221c7badda7ef43fe40592940/bindings/go).
The native libraries still come from Apache's pinned filesystem and S3
companion modules.

The two scalar metadata calls in `metadata.go` supply register-sized result
storage to libffi and decode the low byte. The native ABI and behavior stay
the same. Temporaless imports this copy so Go consumers get the correction
when installing the SDK from Git. The health check recognizes wrapped
OpenDAL errors through Go's standard error API.

Replace this copy once the Go binding and native companion libraries publish
compatible releases for the upstream C ABI migration.
