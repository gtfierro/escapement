fn main() {
    // On macOS the Python interpreter supplies these symbols when it imports the
    // module. Keep direct `cargo build` working as well as maturin's wheel build.
    pyo3_build_config::add_extension_module_link_args();
}
