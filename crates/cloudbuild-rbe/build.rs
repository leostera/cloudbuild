fn main() -> Result<(), Box<dyn std::error::Error>> {
    #[cfg(feature = "codegen")]
    {
        let out_dir = std::path::PathBuf::from("src/gen");
        std::fs::create_dir_all(&out_dir)?;
        tonic_prost_build::configure()
            .out_dir(&out_dir)
            .build_server(true)
            .build_client(true)
            .compile_protos(
                &[
                    "proto/build/bazel/remote/execution/v2/remote_execution.proto",
                    "proto/google/bytestream/bytestream.proto",
                ],
                &["proto"],
            )?;
    }
    Ok(())
}
