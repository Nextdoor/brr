fn main() {
    cc::Build::new()
        .cpp(true)
        .file("csrc/xxph3_wrapper.cc")
        .include("csrc")
        .opt_level(3)
        .compile("xxph3");
}
