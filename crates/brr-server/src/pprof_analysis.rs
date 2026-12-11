//! Analysis logic for pprof protobuf profiles.
//!
//! Extracts flat and cumulative hotspot rankings from a [`Profile`]. Used by the
//! `brr-pprof-top` binary and available for programmatic use.

use std::collections::{HashMap, HashSet};
use std::fmt;

use pprof::protos::Profile;

/// A single ranked entry: function name and its sample value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RankedEntry {
    pub name: String,
    pub value: i64,
}

/// The result of analysing a pprof [`Profile`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnalysisResult {
    /// Flat hotspots — each sample is attributed to its leaf frame only.
    pub flat: Vec<RankedEntry>,
    /// Cumulative hotspots — each sample is attributed to every frame in its
    /// stack (runtime wrapper frames are filtered out).
    pub cumulative: Vec<RankedEntry>,
    /// Sum of all positive sample values.
    pub total: i64,
    /// Human-readable label for the value unit (e.g. `"cpu/nanoseconds"`).
    pub unit_label: String,
}

/// Analyse a pprof [`Profile`] and return flat/cumulative hotspot rankings.
///
/// Returns `Err` if the profile has no sample types or no positive samples.
pub fn analyse(profile: &Profile) -> Result<AnalysisResult, AnalysisError> {
    let value_type = profile
        .sample_type
        .first()
        .ok_or(AnalysisError::NoSampleTypes)?;

    let value_name = string_at(profile, value_type.ty);
    let value_unit = string_at(profile, value_type.unit);
    let unit_label = if value_unit.is_empty() {
        value_name.to_string()
    } else {
        format!("{value_name}/{value_unit}")
    };

    let functions: HashMap<u64, FunctionInfo> = profile
        .function
        .iter()
        .map(|function| (function.id, function_info(profile, function)))
        .collect();

    let locations: HashMap<u64, Vec<String>> = profile
        .location
        .iter()
        .map(|location| (location.id, location_frames(location, &functions)))
        .collect();

    let mut flat = HashMap::<String, i64>::new();
    let mut cumulative = HashMap::<String, i64>::new();
    let mut total = 0i64;

    for sample in &profile.sample {
        let value = sample.value.first().copied().unwrap_or(0);
        if value <= 0 {
            continue;
        }

        total += value;

        if let Some(leaf_location) = sample.location_id.first() {
            if let Some(frames) = locations.get(leaf_location) {
                let leaf_name = frames
                    .first()
                    .cloned()
                    .unwrap_or_else(|| format!("location#{leaf_location}"));
                *flat.entry(leaf_name).or_insert(0) += value;
            }
        }

        let mut seen = HashSet::new();
        for location_id in &sample.location_id {
            if let Some(frames) = locations.get(location_id) {
                for frame in frames {
                    if is_wrapper_frame(frame) {
                        continue;
                    }
                    if seen.insert(frame.clone()) {
                        *cumulative.entry(frame.clone()).or_insert(0) += value;
                    }
                }
            } else {
                let fallback = format!("location#{location_id}");
                if seen.insert(fallback.clone()) {
                    *cumulative.entry(fallback).or_insert(0) += value;
                }
            }
        }
    }

    if total == 0 {
        return Err(AnalysisError::NoPositiveSamples);
    }

    let mut flat_entries: Vec<RankedEntry> = flat
        .into_iter()
        .map(|(name, value)| RankedEntry { name, value })
        .collect();
    flat_entries.sort_by(|left, right| {
        right
            .value
            .cmp(&left.value)
            .then_with(|| left.name.cmp(&right.name))
    });

    let mut cumulative_entries: Vec<RankedEntry> = cumulative
        .into_iter()
        .map(|(name, value)| RankedEntry { name, value })
        .collect();
    cumulative_entries.sort_by(|left, right| {
        right
            .value
            .cmp(&left.value)
            .then_with(|| left.name.cmp(&right.name))
    });

    Ok(AnalysisResult {
        flat: flat_entries,
        cumulative: cumulative_entries,
        total,
        unit_label,
    })
}

/// Format a ranked table for display (used by the CLI).
pub fn format_ranked(
    writer: &mut dyn fmt::Write,
    title: &str,
    entries: &[RankedEntry],
    total: i64,
    top: usize,
    unit: &str,
) -> fmt::Result {
    writeln!(writer, "{title}")?;
    writeln!(writer, "{:>4}  {:>12}  {:>7}  Function", "Rank", unit, "%")?;

    for (index, entry) in entries.iter().take(top).enumerate() {
        let pct = if total > 0 {
            (entry.value as f64 / total as f64) * 100.0
        } else {
            0.0
        };

        writeln!(
            writer,
            "{:>4}  {:>12}  {:>6.2}%  {}",
            index + 1,
            entry.value,
            pct,
            entry.name,
        )?;
    }

    writeln!(writer)?;
    Ok(())
}

/// Errors that can occur during profile analysis.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AnalysisError {
    /// The profile does not contain any sample types.
    NoSampleTypes,
    /// The profile contains no positive samples.
    NoPositiveSamples,
}

impl fmt::Display for AnalysisError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoSampleTypes => write!(f, "profile does not contain sample types"),
            Self::NoPositiveSamples => write!(f, "profile contains no positive samples"),
        }
    }
}

impl std::error::Error for AnalysisError {}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

/// Resolved name and source file for a profiled function.
struct FunctionInfo {
    name: String,
    filename: String,
}

fn string_at(profile: &Profile, idx: i64) -> &str {
    profile
        .string_table
        .get(idx as usize)
        .map_or("<missing>", String::as_str)
}

fn function_name(profile: &Profile, function: &pprof::protos::Function) -> String {
    let name = string_at(profile, function.name).trim();
    if !name.is_empty() {
        return name.to_string();
    }

    let system_name = string_at(profile, function.system_name).trim();
    if !system_name.is_empty() {
        return system_name.to_string();
    }

    let filename = string_at(profile, function.filename).trim();
    if !filename.is_empty() {
        return filename.to_string();
    }

    format!("function#{}", function.id)
}

fn function_info(profile: &Profile, function: &pprof::protos::Function) -> FunctionInfo {
    FunctionInfo {
        name: function_name(profile, function),
        filename: string_at(profile, function.filename).trim().to_string(),
    }
}

/// Format a frame with optional source location (file:line).
fn format_frame(name: &str, filename: &str, line: i64) -> String {
    if !filename.is_empty() && line > 0 {
        format!("{name} ({filename}:{line})")
    } else if !filename.is_empty() {
        format!("{name} ({filename})")
    } else {
        name.to_string()
    }
}

fn location_frames(
    location: &pprof::protos::Location,
    functions: &HashMap<u64, FunctionInfo>,
) -> Vec<String> {
    let mut frames = Vec::new();
    let mut seen = HashSet::new();

    for line in &location.line {
        if let Some(info) = functions.get(&line.function_id) {
            let display = format_frame(&info.name, &info.filename, line.line);
            if seen.insert(display.clone()) {
                frames.push(display);
            }
        }
    }

    if frames.is_empty() {
        frames.push(format!("0x{:x}", location.address));
    }

    frames
}

fn is_wrapper_frame(name: &str) -> bool {
    [
        "std::sys::thread::unix::Thread::new::thread_start",
        "std::thread::Builder::spawn_unchecked_",
        "std::sys::backtrace::__rust_begin_short_backtrace",
        "std::panicking::catch_unwind",
        "std::panic::catch_unwind",
        "core::ops::function::FnOnce::call_once",
        "AssertUnwindSafe",
        "alloc::boxed::Box<F,A> as core::ops::function::FnOnce",
    ]
    .iter()
    .any(|pattern| name.contains(pattern))
}

#[cfg(test)]
mod tests;
