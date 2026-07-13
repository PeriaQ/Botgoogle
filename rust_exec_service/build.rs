fn main() {
    let proto = "proto/execution.proto";
    tonic_build::configure()
        .build_server(true)
        .build_client(false)
        .compile_protos(&[proto], &["proto"])
        .expect("failed to compile protos");

    println!("cargo:rerun-if-changed={proto}");
}
