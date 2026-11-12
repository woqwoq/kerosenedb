fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_prost_build::configure().compile_protos(&["src/proto/droplet.proto"], &["src/proto/"])?;
    Ok(())
}
