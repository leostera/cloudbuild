use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    cloudbuild::cli::entrypoint().await
}
