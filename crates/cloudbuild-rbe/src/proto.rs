//! Checked-in REAPI v2.2 + ByteStream + Operations generated protobuf/gRPC modules.
//!
//! Regenerate with `cargo check -p cloudbuild-rbe --features codegen` (requires `protoc`).

#![allow(clippy::all, clippy::pedantic, dead_code, unused_imports, missing_docs)]

pub mod google {
    pub mod rpc {
        include!("gen/google.rpc.rs");
    }
    pub mod longrunning {
        include!("gen/google.longrunning.rs");
    }
    pub mod bytestream {
        include!("gen/google.bytestream.rs");
    }
}

pub mod build {
    pub mod bazel {
        pub mod semver {
            include!("gen/build.bazel.semver.rs");
        }
        pub mod remote {
            pub mod execution {
                pub mod v2 {
                    include!("gen/build.bazel.remote.execution.v2.rs");
                }
            }
        }
    }
}
