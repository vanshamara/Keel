use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc_path = protoc_bin_vendored::protoc_bin_path()?;
    std::env::set_var("PROTOC", protoc_path);

    let proto_files = ["proto/raft.proto", "proto/kv.proto"];
    for proto_file in proto_files {
        println!("cargo:rerun-if-changed={proto_file}");
    }

    let descriptor_path = PathBuf::from(std::env::var("OUT_DIR")?).join("keel_descriptor.bin");

    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .file_descriptor_set_path(descriptor_path)
        .compile_protos(&proto_files, &["proto"])?;

    Ok(())
}
