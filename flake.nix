{
  description = "brr - BRR";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
    fenix = {
      url = "github:nix-community/fenix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = { self, nixpkgs, flake-utils, fenix, ... }:
    flake-utils.lib.eachSystem [ "aarch64-darwin" "x86_64-linux" "aarch64-linux" ] (system:
      let
        pkgs = import nixpkgs { inherit system; };

        # Stable Rust toolchain, pinned to an exact version via fenix so the dev
        # shell, CI, and the devcontainer all use the same compiler as the
        # Docker image (rust:1.95). Sourcing it from fenix (rather than the
        # floating nixpkgs `rustc`) keeps the version deterministic. Bump by
        # changing `channel` and updating `sha256` — nix prints the correct hash
        # on a mismatch, or run:
        #   nix-prefetch-url https://static.rust-lang.org/dist/channel-rust-<ver>.toml
        rustStable = (fenix.packages.${system}.toolchainOf {
          channel = "1.95.0";
          sha256 = "sha256-gh/xTkxKHL4eiRXzWv8KP7vfjSk61Iq48x47BEDFgfk=";
        }).withComponents [
          "rustc"
          "cargo"
          "clippy"
          "rustfmt"
          "rust-analyzer"
          "rust-src"
        ];

        # Nightly Rust toolchain (minimal — only used for cargo-fuzz).
        # Pinned via fenix; bump by running: nix flake update fenix
        nightlyRust = fenix.packages.${system}.minimal.toolchain;

        # Wrap cargo-fuzz to use nightly rustc/cargo without polluting PATH.
        # cargo-fuzz shells out to `cargo` and `rustc`; this wrapper ensures
        # those resolve to the nightly toolchain.
        cargo-fuzz-wrapped = pkgs.writeShellScriptBin "cargo-fuzz" ''
          export PATH="${nightlyRust}/bin:$PATH"
          exec ${pkgs.cargo-fuzz}/bin/cargo-fuzz "$@"
        '';

        # Nightly Rust toolchain with Miri, for undefined-behavior checking.
        # Miri interprets MIR and detects UB (out-of-bounds, use-after-free,
        # invalid values, strict-provenance/aliasing violations) in pure-Rust
        # code paths and their dependencies. It only ships on nightly and needs
        # rust-src to build its sysroot. `complete` pins to the most recent
        # nightly where every component — including miri — is available, which
        # avoids the common "miri missing for today's nightly" breakage.
        miriToolchain = fenix.packages.${system}.complete.withComponents [
          "cargo"
          "rustc"
          "rust-src"
          "miri"
        ];

        # Wrap `cargo miri` so it drives the nightly toolchain without putting
        # nightly cargo/rustc on the dev shell's PATH (which uses pinned stable).
        # When the stable `cargo` dispatches this subcommand it exports CARGO (and
        # the shell exports RUSTC) pointing at the stable toolchain; cargo-miri
        # would then build its sysroot with stable cargo and hit "-Z on stable".
        # So we re-point CARGO/RUSTC at nightly and put it first on PATH.
        # RUSTC_WRAPPER (sccache) and RUSTFLAGS (mold linker) are stripped too:
        # Miri runs its own rustc shim and links nothing, so both break it.
        cargo-miri-wrapped = pkgs.writeShellScriptBin "cargo-miri" ''
          export PATH="${miriToolchain}/bin:$PATH"
          export CARGO="${miriToolchain}/bin/cargo"
          export RUSTC="${miriToolchain}/bin/rustc"
          unset RUSTC_WRAPPER RUSTFLAGS
          exec ${miriToolchain}/bin/cargo-miri "$@"
        '';

        # Wrap `cargo asan` to run tests under AddressSanitizer. Sanitizers are
        # nightly-only (-Zsanitizer); the minimal nightly toolchain ships the
        # ASan runtime (librustc-nightly_rt.asan.a), which is how cargo-fuzz
        # already sanitizes fuzz targets. Like cargo-miri, CARGO/RUSTC are
        # re-pointed at nightly because stable cargo exports them when
        # dispatching the subcommand. RUSTFLAGS is appended to (not replaced)
        # so the mold-linker flags from the shell hook still apply — ASan's
        # runtime is linked by rustc as a staticlib, which mold handles fine.
        # Build-ish invocations must pass an explicit --target (e.g.
        # aarch64-unknown-linux-gnu): that is what keeps build scripts and
        # proc macros unsanitized. The wrapper enforces it because forgetting
        # it fails much later with a confusing link/dlopen error.
        cargo-asan-wrapped = pkgs.writeShellScriptBin "cargo-asan" ''
          export PATH="${nightlyRust}/bin:$PATH"
          export CARGO="${nightlyRust}/bin/cargo"
          export RUSTC="${nightlyRust}/bin/rustc"
          export RUSTFLAGS="''${RUSTFLAGS:+$RUSTFLAGS }-Zsanitizer=address"
          # Symbolize reports. LeakSanitizer matches suppressions against
          # function names, so without a symbolizer no entry in
          # .lsan-suppressions can match. A caller-set path wins.
          export ASAN_SYMBOLIZER_PATH="''${ASAN_SYMBOLIZER_PATH:-${llvmBintools}/bin/llvm-symbolizer}"
          # Load the repo's leak suppressions (leaks inside foreign libraries
          # — see the file's comments). Same rules as the TSan wrapper below:
          # appended to any caller-set LSAN_OPTIONS, a caller-provided
          # suppressions= wins, and the wrapper still works outside a checkout.
          # The path is quoted for the sanitizer's own option parser, which
          # splits on spaces and colons. That parser has no escape for the
          # quote character, so use the one the path does not contain.
          case "''${LSAN_OPTIONS:-}" in
            suppressions=*|*" suppressions="*|*:suppressions=*) ;;
            *)
              repo_root=$(${pkgs.git}/bin/git rev-parse --show-toplevel 2>/dev/null) || repo_root=""
              if [ -n "$repo_root" ] && [ -f "$repo_root/.lsan-suppressions" ]; then
                case "$repo_root" in
                  *"'"*'"'*|*'"'*"'"*)
                    echo "cargo asan: cannot load .lsan-suppressions from a path with both quote characters: $repo_root" >&2
                    exit 1
                    ;;
                  *"'"*) lsan_quote='"' ;;
                  *) lsan_quote="'" ;;
                esac
                export LSAN_OPTIONS="''${LSAN_OPTIONS:+$LSAN_OPTIONS }suppressions=$lsan_quote$repo_root/.lsan-suppressions$lsan_quote"
              fi
              ;;
          esac
          # Drop the subcommand name when dispatched as `cargo asan …` so the
          # remaining args go straight to nightly cargo.
          if [ "$1" = "asan" ]; then shift; fi
          case "$1" in
            build|check|clippy|test|nextest|run|bench)
              case " $* " in
                *" --target "*|*" --target="*) ;;
                *)
                  echo "cargo asan: pass an explicit --target <triple> (keeps build scripts and proc macros unsanitized)" >&2
                  exit 1
                  ;;
              esac
              ;;
          esac
          exec ${nightlyRust}/bin/cargo "$@"
        '';

        # Nightly toolchain for ThreadSanitizer. Unlike ASan, TSan needs every
        # synchronization operation instrumented — including std's — or it
        # reports false races around uninstrumented sync; that means
        # -Zbuild-std, which needs rust-src. The TSan runtime
        # (librustc-nightly_rt.tsan.a) also isn't in the minimal profile's
        # host libs, so this pulls from `complete` like the Miri toolchain.
        tsanToolchain = fenix.packages.${system}.complete.withComponents [
          "cargo"
          "rustc"
          "rust-src"
        ];

        # Wrap `cargo tsan` to run tests under ThreadSanitizer. Mirrors
        # cargo-asan: CARGO/RUSTC re-pointed at nightly, RUSTFLAGS appended to,
        # explicit --target enforced (keeps build scripts and proc macros
        # unsanitized). Additionally injects -Zbuild-std into build-ish
        # invocations because TSan is unusable without an instrumented std —
        # forgetting it doesn't fail the build, it silently produces false
        # positives and misses real races.
        cargo-tsan-wrapped = pkgs.writeShellScriptBin "cargo-tsan" ''
          export PATH="${tsanToolchain}/bin:$PATH"
          export CARGO="${tsanToolchain}/bin/cargo"
          export RUSTC="${tsanToolchain}/bin/rustc"
          export RUSTFLAGS="''${RUSTFLAGS:+$RUSTFLAGS }-Zsanitizer=thread"
          # Load the repo's suppressions file (false positives around the
          # io_uring data plane — see the file's comments). Appended to any
          # caller-set TSAN_OPTIONS so tuning an unrelated knob doesn't
          # silently drop the suppressions; a caller-provided suppressions=
          # wins. Guarded so the wrapper still works outside a checkout.
          # Anchored so only a real suppressions= option short-circuits;
          # a plain substring match would trip on print_suppressions=1,
          # the knob set precisely when triaging what got suppressed.
          case "''${TSAN_OPTIONS:-}" in
            suppressions=*|*" suppressions="*|*:suppressions=*) ;;
            *)
              repo_root=$(${pkgs.git}/bin/git rev-parse --show-toplevel 2>/dev/null) || repo_root=""
              if [ -n "$repo_root" ] && [ -f "$repo_root/.tsan-suppressions" ]; then
                export TSAN_OPTIONS="''${TSAN_OPTIONS:+$TSAN_OPTIONS }suppressions=$repo_root/.tsan-suppressions"
              fi
              ;;
          esac
          # Drop the subcommand name when dispatched as `cargo tsan …` so the
          # remaining args go straight to nightly cargo.
          if [ "$1" = "tsan" ]; then shift; fi
          case "$1" in
            nextest)
              # cargo-nextest rejects flags between the tool name and its
              # subcommand, so the -Zbuild-std injection below can't reach it.
              echo "cargo tsan: nextest is not supported (needs -Zbuild-std); use \`cargo tsan test\`" >&2
              exit 1
              ;;
            build|check|clippy|test|run|bench)
              case " $* " in
                *" --target "*|*" --target="*) ;;
                *)
                  echo "cargo tsan: pass an explicit --target <triple> (keeps build scripts and proc macros unsanitized)" >&2
                  exit 1
                  ;;
              esac
              subcmd="$1"; shift
              set -- "$subcmd" -Zbuild-std "$@"
              ;;
          esac
          exec ${tsanToolchain}/bin/cargo "$@"
        '';

        # Darwin-specific dependencies
        darwinDeps = pkgs.lib.optionals pkgs.stdenv.isDarwin (with pkgs; [
          libiconv
        ]);

        # Build dependencies (for bindgen/rocksdb)
        buildDeps = with pkgs; [
          libclang.lib
          clang
          pkg-config
          stdenv.cc.cc.lib  # C++ standard library for rocksdb compilation
          rocksdb  # Pre-built RocksDB library
          openssl  # Required by reqwest with native-tls
        ] ++ darwinDeps ++ pkgs.lib.optionals pkgs.stdenv.isLinux (with pkgs; [
          liburing  # Required by rocksdb io-uring feature
        ]);

        # Linux-only tools (benchmark tools, mold linker, integration test tools)
        linuxDeps = pkgs.lib.optionals pkgs.stdenv.isLinux (with pkgs; [
          mold
          valgrind          # Required by iai-callgrind benchmarks
          valkey            # Valkey-compatible server for benchmarks
          memtier-benchmark # Valkey benchmarking tool
          fio               # Disk I/O benchmarking tool
          linuxPackages.perf # CPU profiling (perf record/stat/report)
          inferno           # Flamegraph + differential flamegraph tooling (scripts/profile-*.sh)
          sysstat           # iostat for disk I/O stats
          util-linux        # lsblk for disk info
          # Integration test tools
          kind              # Kubernetes in Docker
          kubectl           # Kubernetes CLI
          kubernetes-helm   # Helm package manager
          awscli2           # AWS CLI for S3 operations (fuzz corpus, MinIO)
        ]);

        # Development tools
        devTools = with pkgs; [
          rustStable
          cargo-llvm-cov
          cargo-nextest
          cargo-audit
          prek
          git-spice
          beads
          sccache
          # Java/Scala for producer-scala
          openjdk17
          sbt
          # CLI tools (redis-cli works on all platforms)
          redis
          # Fuzzing (cargo fuzz uses nightly internally via wrapper)
          cargo-fuzz-wrapped
          # Undefined-behavior checking (cargo miri uses nightly via wrapper)
          cargo-miri-wrapped
          # AddressSanitizer test runs (cargo asan uses nightly via wrapper)
          cargo-asan-wrapped
          # ThreadSanitizer test runs (cargo tsan uses nightly via wrapper)
          cargo-tsan-wrapped
        ] ++ linuxDeps;

        # LLVM tools needed for cargo-llvm-cov
        llvmBintools = pkgs.llvmPackages.bintools-unwrapped;

      in {
        devShells.default = pkgs.mkShell {
          buildInputs = buildDeps ++ devTools;

          shellHook = ''
            export LIBCLANG_PATH="${pkgs.libclang.lib}/lib"

            # Use pre-built RocksDB instead of compiling from source
            export ROCKSDB_LIB_DIR="${pkgs.rocksdb}/lib"

            # Point to OpenSSL for reqwest/native-tls
            export OPENSSL_DIR="${pkgs.openssl.dev}"
            export OPENSSL_LIB_DIR="${pkgs.openssl.out}/lib"
            export OPENSSL_INCLUDE_DIR="${pkgs.openssl.dev}/include"

            # Use clang as C/C++ compiler
            export CC="${pkgs.clang}/bin/clang"
            export CXX="${pkgs.clang}/bin/clang++"

            # Use mold linker for faster linking (Linux only)
            if [[ "$(uname)" == "Linux" ]]; then
              export RUSTFLAGS="-C linker=clang -C link-arg=-fuse-ld=mold"
            fi

            # LLVM tools for cargo-llvm-cov
            export LLVM_COV="${llvmBintools}/bin/llvm-cov"
            export LLVM_PROFDATA="${llvmBintools}/bin/llvm-profdata"

            # Enable sccache for faster builds
            export RUSTC_WRAPPER="${pkgs.sccache}/bin/sccache"
            export SCCACHE_DIR="$HOME/.cache/sccache"
          '';
        };
      }
    );
}
