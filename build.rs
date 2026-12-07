//! Compile `proto/bookie/v1/bookie.proto` into client stubs.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_prost_build::configure()
        .build_server(false)
        .compile_protos(&["proto/bookie/v1/bookie.proto"], &["proto"])?;
    Ok(())
}
