use std::fs;
use std::path::PathBuf;

use anyhow::{Context, Result};
use brr_server::pprof_analysis::{analyse, format_ranked};
use pprof::protos::{Message, Profile};

fn usage() {
    eprintln!(
        "Usage: brr-pprof-top --input FILE [--top N]\n\
         Decode a pprof protobuf (or gzipped protobuf) and print the hottest\n\
         flat and cumulative frames."
    );
}

fn parse_args() -> Result<(PathBuf, usize)> {
    let mut input = None;
    let mut top = 20usize;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--input" => {
                let value = args.next().context("--input requires a value")?;
                input = Some(PathBuf::from(value));
            }
            "--top" => {
                let value = args.next().context("--top requires a value")?;
                top = value
                    .parse()
                    .with_context(|| format!("invalid --top value: {value}"))?;
            }
            "--help" | "-h" => {
                usage();
                std::process::exit(0);
            }
            other => anyhow::bail!("unknown argument: {other}"),
        }
    }

    let input = input.context("--input is required")?;
    Ok((input, top))
}

/// Decode a pprof protobuf, transparently decompressing gzip if detected.
fn decode_profile(bytes: &[u8]) -> Result<Profile> {
    // Gzip magic number: 0x1f 0x8b
    if bytes.len() >= 2 && bytes[0] == 0x1f && bytes[1] == 0x8b {
        use flate2::read::GzDecoder;
        use std::io::Read as _;

        let mut decoder = GzDecoder::new(bytes);
        let mut raw = Vec::new();
        decoder
            .read_to_end(&mut raw)
            .context("failed to decompress gzipped input")?;
        Profile::decode(raw.as_slice()).context("failed to decode decompressed protobuf")
    } else {
        Profile::decode(bytes).context("failed to decode protobuf")
    }
}

fn main() -> Result<()> {
    let (input, top) = parse_args().inspect_err(|_| usage())?;
    let bytes = fs::read(&input).with_context(|| format!("failed to read {}", input.display()))?;
    let profile =
        decode_profile(&bytes).with_context(|| format!("failed to decode {}", input.display()))?;

    let result = analyse(&profile).map_err(|e| anyhow::anyhow!("{e}"))?;

    println!("Profile: {}", input.display());
    println!("Metric: {}", result.unit_label);
    println!("Total: {}", result.total);
    println!();

    let mut stdout = String::new();
    format_ranked(
        &mut stdout,
        "Flat Hotspots",
        &result.flat,
        result.total,
        top,
        &result.unit_label,
    )
    .unwrap();
    format_ranked(
        &mut stdout,
        "Cumulative Hotspots (runtime wrappers filtered)",
        &result.cumulative,
        result.total,
        top,
        &result.unit_label,
    )
    .unwrap();

    print!("{stdout}");

    Ok(())
}
