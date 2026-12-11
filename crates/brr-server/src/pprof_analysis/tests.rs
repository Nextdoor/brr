use super::*;
use pprof::protos::{Function, Line, Location, Profile, Sample, ValueType};

/// Build a minimal profile for testing.
fn make_profile(
    string_table: Vec<&str>,
    sample_type: Vec<ValueType>,
    functions: Vec<Function>,
    locations: Vec<Location>,
    samples: Vec<Sample>,
) -> Profile {
    Profile {
        string_table: string_table.into_iter().map(String::from).collect(),
        sample_type,
        function: functions,
        location: locations,
        sample: samples,
        ..Default::default()
    }
}

fn value_type(ty: i64, unit: i64) -> ValueType {
    ValueType { ty, unit }
}

// -- string_at -----------------------------------------------------------

#[test]
fn string_at_valid_index() {
    let profile = make_profile(vec!["", "hello"], vec![], vec![], vec![], vec![]);
    assert_eq!(string_at(&profile, 1), "hello");
}

#[test]
fn string_at_out_of_bounds() {
    let profile = make_profile(vec![""], vec![], vec![], vec![], vec![]);
    assert_eq!(string_at(&profile, 99), "<missing>");
}

// -- function_name -------------------------------------------------------

#[test]
fn function_name_uses_name_field() {
    // string_table: [0]="" [1]="my_func" [2]="sys_name" [3]="file.rs"
    let profile = make_profile(
        vec!["", "my_func", "sys_name", "file.rs"],
        vec![],
        vec![],
        vec![],
        vec![],
    );
    let func = Function {
        id: 1,
        name: 1,
        system_name: 2,
        filename: 3,
        start_line: 0,
    };
    assert_eq!(function_name(&profile, &func), "my_func");
}

#[test]
fn function_name_falls_back_to_system_name() {
    let profile = make_profile(
        vec!["", "sys_name", "file.rs"],
        vec![],
        vec![],
        vec![],
        vec![],
    );
    let func = Function {
        id: 1,
        name: 0, // empty string
        system_name: 1,
        filename: 2,
        start_line: 0,
    };
    assert_eq!(function_name(&profile, &func), "sys_name");
}

#[test]
fn function_name_falls_back_to_filename() {
    let profile = make_profile(vec!["", "file.rs"], vec![], vec![], vec![], vec![]);
    let func = Function {
        id: 1,
        name: 0,
        system_name: 0,
        filename: 1,
        start_line: 0,
    };
    assert_eq!(function_name(&profile, &func), "file.rs");
}

#[test]
fn function_name_falls_back_to_id() {
    let profile = make_profile(vec![""], vec![], vec![], vec![], vec![]);
    let func = Function {
        id: 42,
        name: 0,
        system_name: 0,
        filename: 0,
        start_line: 0,
    };
    assert_eq!(function_name(&profile, &func), "function#42");
}

// -- location_frames -----------------------------------------------------

fn info(name: &str, filename: &str) -> FunctionInfo {
    FunctionInfo {
        name: name.to_string(),
        filename: filename.to_string(),
    }
}

#[test]
fn location_frames_resolves_functions() {
    let mut functions = HashMap::new();
    functions.insert(1, info("alpha", ""));
    functions.insert(2, info("beta", ""));

    let loc = Location {
        id: 10,
        address: 0x1000,
        line: vec![
            Line {
                function_id: 1,
                line: 10,
            },
            Line {
                function_id: 2,
                line: 20,
            },
        ],
        ..Default::default()
    };

    let frames = location_frames(&loc, &functions);
    assert_eq!(frames, vec!["alpha", "beta"]);
}

#[test]
fn location_frames_includes_source_location() {
    let mut functions = HashMap::new();
    functions.insert(1, info("alpha", "src/main.rs"));
    functions.insert(2, info("beta", "src/lib.rs"));

    let loc = Location {
        id: 10,
        address: 0x1000,
        line: vec![
            Line {
                function_id: 1,
                line: 42,
            },
            Line {
                function_id: 2,
                line: 99,
            },
        ],
        ..Default::default()
    };

    let frames = location_frames(&loc, &functions);
    assert_eq!(
        frames,
        vec!["alpha (src/main.rs:42)", "beta (src/lib.rs:99)"]
    );
}

#[test]
fn location_frames_omits_line_when_zero() {
    let mut functions = HashMap::new();
    functions.insert(1, info("alpha", "src/main.rs"));

    let loc = Location {
        id: 10,
        address: 0x1000,
        line: vec![Line {
            function_id: 1,
            line: 0,
        }],
        ..Default::default()
    };

    let frames = location_frames(&loc, &functions);
    assert_eq!(frames, vec!["alpha (src/main.rs)"]);
}

#[test]
fn location_frames_deduplicates() {
    let mut functions = HashMap::new();
    functions.insert(1, info("alpha", ""));

    let loc = Location {
        id: 10,
        address: 0x1000,
        line: vec![
            Line {
                function_id: 1,
                line: 10,
            },
            Line {
                function_id: 1,
                line: 10,
            },
        ],
        ..Default::default()
    };

    let frames = location_frames(&loc, &functions);
    assert_eq!(frames, vec!["alpha"]);
}

#[test]
fn location_frames_different_lines_not_deduped() {
    let mut functions = HashMap::new();
    functions.insert(1, info("alpha", "src/main.rs"));

    let loc = Location {
        id: 10,
        address: 0x1000,
        line: vec![
            Line {
                function_id: 1,
                line: 10,
            },
            Line {
                function_id: 1,
                line: 20,
            },
        ],
        ..Default::default()
    };

    let frames = location_frames(&loc, &functions);
    assert_eq!(
        frames,
        vec!["alpha (src/main.rs:10)", "alpha (src/main.rs:20)"]
    );
}

#[test]
fn location_frames_falls_back_to_address() {
    let functions = HashMap::new();
    let loc = Location {
        id: 10,
        address: 0xdead,
        line: vec![],
        ..Default::default()
    };

    let frames = location_frames(&loc, &functions);
    assert_eq!(frames, vec!["0xdead"]);
}

// -- is_wrapper_frame ----------------------------------------------------

#[test]
fn is_wrapper_frame_detects_known_wrappers() {
    assert!(is_wrapper_frame(
        "std::sys::thread::unix::Thread::new::thread_start"
    ));
    assert!(is_wrapper_frame(
        "std::sys::backtrace::__rust_begin_short_backtrace"
    ));
    assert!(is_wrapper_frame(
        "core::ops::function::FnOnce::call_once{{vtable.shim}}"
    ));
    assert!(is_wrapper_frame("std::panicking::catch_unwind"));
    assert!(is_wrapper_frame("std::panic::catch_unwind"));
    assert!(is_wrapper_frame(
        "alloc::boxed::Box<F,A> as core::ops::function::FnOnce"
    ));
}

#[test]
fn is_wrapper_frame_allows_normal_frames() {
    assert!(!is_wrapper_frame("my_crate::do_work"));
    assert!(!is_wrapper_frame("tokio::runtime::block_on"));
    assert!(!is_wrapper_frame(""));
}

// -- analyse -------------------------------------------------------------

#[test]
fn analyse_no_sample_types() {
    let profile = make_profile(vec![""], vec![], vec![], vec![], vec![]);
    assert_eq!(analyse(&profile), Err(AnalysisError::NoSampleTypes));
}

#[test]
fn analyse_no_positive_samples() {
    let profile = make_profile(
        vec!["", "cpu", "nanoseconds"],
        vec![value_type(1, 2)],
        vec![],
        vec![],
        vec![Sample {
            location_id: vec![],
            value: vec![0],
            label: vec![],
        }],
    );
    assert_eq!(analyse(&profile), Err(AnalysisError::NoPositiveSamples));
}

#[test]
fn analyse_basic_flat_and_cumulative() {
    // string_table: [0]="" [1]="cpu" [2]="nanoseconds" [3]="leaf_fn" [4]="parent_fn"
    let profile = make_profile(
        vec!["", "cpu", "nanoseconds", "leaf_fn", "parent_fn"],
        vec![value_type(1, 2)],
        vec![
            Function {
                id: 1,
                name: 3,
                system_name: 0,
                filename: 0,
                start_line: 0,
            },
            Function {
                id: 2,
                name: 4,
                system_name: 0,
                filename: 0,
                start_line: 0,
            },
        ],
        vec![
            Location {
                id: 100,
                address: 0x1000,
                line: vec![Line {
                    function_id: 1,
                    line: 10,
                }],
                ..Default::default()
            },
            Location {
                id: 200,
                address: 0x2000,
                line: vec![Line {
                    function_id: 2,
                    line: 20,
                }],
                ..Default::default()
            },
        ],
        vec![Sample {
            location_id: vec![100, 200], // leaf is 100 (leaf_fn), caller is 200 (parent_fn)
            value: vec![42],
            label: vec![],
        }],
    );

    let result = analyse(&profile).unwrap();
    assert_eq!(result.total, 42);
    assert_eq!(result.unit_label, "cpu/nanoseconds");

    // Flat: only leaf_fn
    assert_eq!(result.flat.len(), 1);
    assert_eq!(result.flat[0].name, "leaf_fn");
    assert_eq!(result.flat[0].value, 42);

    // Cumulative: both leaf_fn and parent_fn
    assert_eq!(result.cumulative.len(), 2);
    let cum_names: Vec<&str> = result.cumulative.iter().map(|e| e.name.as_str()).collect();
    assert!(cum_names.contains(&"leaf_fn"));
    assert!(cum_names.contains(&"parent_fn"));
}

#[test]
fn analyse_filters_wrapper_frames_from_cumulative() {
    // string_table: [0]="" [1]="cpu" [2]="ns" [3]="real_fn"
    //               [4]="core::ops::function::FnOnce::call_once"
    let profile = make_profile(
        vec![
            "",
            "cpu",
            "ns",
            "real_fn",
            "core::ops::function::FnOnce::call_once",
        ],
        vec![value_type(1, 2)],
        vec![
            Function {
                id: 1,
                name: 3,
                system_name: 0,
                filename: 0,
                start_line: 0,
            },
            Function {
                id: 2,
                name: 4,
                system_name: 0,
                filename: 0,
                start_line: 0,
            },
        ],
        vec![
            Location {
                id: 100,
                address: 0x1000,
                line: vec![Line {
                    function_id: 1,
                    line: 10,
                }],
                ..Default::default()
            },
            Location {
                id: 200,
                address: 0x2000,
                line: vec![Line {
                    function_id: 2,
                    line: 20,
                }],
                ..Default::default()
            },
        ],
        vec![Sample {
            location_id: vec![100, 200],
            value: vec![10],
            label: vec![],
        }],
    );

    let result = analyse(&profile).unwrap();
    // Cumulative should only have real_fn, not the wrapper
    assert_eq!(result.cumulative.len(), 1);
    assert_eq!(result.cumulative[0].name, "real_fn");
}

#[test]
fn analyse_multiple_samples_accumulate() {
    // Two samples both hitting the same leaf
    let profile = make_profile(
        vec!["", "cpu", "ns", "hot_fn"],
        vec![value_type(1, 2)],
        vec![Function {
            id: 1,
            name: 3,
            system_name: 0,
            filename: 0,
            start_line: 0,
        }],
        vec![Location {
            id: 100,
            address: 0x1000,
            line: vec![Line {
                function_id: 1,
                line: 10,
            }],
            ..Default::default()
        }],
        vec![
            Sample {
                location_id: vec![100],
                value: vec![30],
                label: vec![],
            },
            Sample {
                location_id: vec![100],
                value: vec![70],
                label: vec![],
            },
        ],
    );

    let result = analyse(&profile).unwrap();
    assert_eq!(result.total, 100);
    assert_eq!(result.flat[0].name, "hot_fn");
    assert_eq!(result.flat[0].value, 100);
}

#[test]
fn analyse_sorts_by_value_desc_then_name_asc() {
    let profile = make_profile(
        vec!["", "cpu", "ns", "beta", "alpha", "gamma"],
        vec![value_type(1, 2)],
        vec![
            Function {
                id: 1,
                name: 3, // beta
                system_name: 0,
                filename: 0,
                start_line: 0,
            },
            Function {
                id: 2,
                name: 4, // alpha
                system_name: 0,
                filename: 0,
                start_line: 0,
            },
            Function {
                id: 3,
                name: 5, // gamma
                system_name: 0,
                filename: 0,
                start_line: 0,
            },
        ],
        vec![
            Location {
                id: 100,
                address: 0x1000,
                line: vec![Line {
                    function_id: 1,
                    line: 0,
                }],
                ..Default::default()
            },
            Location {
                id: 200,
                address: 0x2000,
                line: vec![Line {
                    function_id: 2,
                    line: 0,
                }],
                ..Default::default()
            },
            Location {
                id: 300,
                address: 0x3000,
                line: vec![Line {
                    function_id: 3,
                    line: 0,
                }],
                ..Default::default()
            },
        ],
        vec![
            Sample {
                location_id: vec![100], // beta
                value: vec![50],
                label: vec![],
            },
            Sample {
                location_id: vec![200], // alpha — same value as beta
                value: vec![50],
                label: vec![],
            },
            Sample {
                location_id: vec![300], // gamma — highest
                value: vec![100],
                label: vec![],
            },
        ],
    );

    let result = analyse(&profile).unwrap();
    // gamma (100), then alpha (50, "a" < "b"), then beta (50)
    assert_eq!(result.flat[0].name, "gamma");
    assert_eq!(result.flat[0].value, 100);
    assert_eq!(result.flat[1].name, "alpha");
    assert_eq!(result.flat[1].value, 50);
    assert_eq!(result.flat[2].name, "beta");
    assert_eq!(result.flat[2].value, 50);
}

#[test]
fn analyse_skips_negative_and_zero_samples() {
    let profile = make_profile(
        vec!["", "cpu", "ns", "fn_a"],
        vec![value_type(1, 2)],
        vec![Function {
            id: 1,
            name: 3,
            system_name: 0,
            filename: 0,
            start_line: 0,
        }],
        vec![Location {
            id: 100,
            address: 0x1000,
            line: vec![Line {
                function_id: 1,
                line: 0,
            }],
            ..Default::default()
        }],
        vec![
            Sample {
                location_id: vec![100],
                value: vec![0], // zero — skipped
                label: vec![],
            },
            Sample {
                location_id: vec![100],
                value: vec![-5], // negative — skipped
                label: vec![],
            },
            Sample {
                location_id: vec![100],
                value: vec![7], // positive — counted
                label: vec![],
            },
        ],
    );

    let result = analyse(&profile).unwrap();
    assert_eq!(result.total, 7);
    assert_eq!(result.flat[0].value, 7);
}

#[test]
fn analyse_unit_label_without_unit() {
    // value_unit index points to empty string
    let profile = make_profile(
        vec!["", "samples"],
        vec![value_type(1, 0)], // unit index 0 = ""
        vec![Function {
            id: 1,
            name: 1,
            system_name: 0,
            filename: 0,
            start_line: 0,
        }],
        vec![Location {
            id: 100,
            address: 0x1000,
            line: vec![Line {
                function_id: 1,
                line: 0,
            }],
            ..Default::default()
        }],
        vec![Sample {
            location_id: vec![100],
            value: vec![1],
            label: vec![],
        }],
    );

    let result = analyse(&profile).unwrap();
    assert_eq!(result.unit_label, "samples");
}

#[test]
fn analyse_unknown_location_in_cumulative() {
    // Sample references a location_id that doesn't exist in the profile
    let profile = make_profile(
        vec!["", "cpu", "ns", "leaf_fn"],
        vec![value_type(1, 2)],
        vec![Function {
            id: 1,
            name: 3,
            system_name: 0,
            filename: 0,
            start_line: 0,
        }],
        vec![Location {
            id: 100,
            address: 0x1000,
            line: vec![Line {
                function_id: 1,
                line: 0,
            }],
            ..Default::default()
        }],
        vec![Sample {
            location_id: vec![100, 999], // 999 doesn't exist
            value: vec![5],
            label: vec![],
        }],
    );

    let result = analyse(&profile).unwrap();
    let cum_names: Vec<&str> = result.cumulative.iter().map(|e| e.name.as_str()).collect();
    assert!(cum_names.contains(&"leaf_fn"));
    assert!(cum_names.contains(&"location#999"));
}

// -- format_ranked -------------------------------------------------------

#[test]
fn format_ranked_basic() {
    let entries = vec![
        RankedEntry {
            name: "hot".into(),
            value: 80,
        },
        RankedEntry {
            name: "warm".into(),
            value: 20,
        },
    ];
    let mut buf = String::new();
    format_ranked(&mut buf, "Test Title", &entries, 100, 10, "cpu/ns").unwrap();

    assert!(buf.contains("Test Title"));
    assert!(buf.contains("hot"));
    assert!(buf.contains("warm"));
    assert!(buf.contains("80.00%"));
    assert!(buf.contains("20.00%"));
}

#[test]
fn format_ranked_respects_top_limit() {
    let entries = vec![
        RankedEntry {
            name: "a".into(),
            value: 3,
        },
        RankedEntry {
            name: "b".into(),
            value: 2,
        },
        RankedEntry {
            name: "c".into(),
            value: 1,
        },
    ];
    let mut buf = String::new();
    format_ranked(&mut buf, "Title", &entries, 6, 2, "unit").unwrap();

    // Count ranked data lines (contain a numeric percentage like "50.00%")
    let data_lines: Vec<&str> = buf
        .lines()
        .filter(|line| {
            line.contains('%') && line.trim_start().starts_with(|c: char| c.is_ascii_digit())
        })
        .collect();
    assert_eq!(
        data_lines.len(),
        2,
        "top=2 should produce exactly 2 ranked lines"
    );
    assert!(data_lines[0].contains("a"));
    assert!(data_lines[1].contains("b"));
}

#[test]
fn format_ranked_zero_total() {
    let entries = vec![RankedEntry {
        name: "fn".into(),
        value: 5,
    }];
    let mut buf = String::new();
    format_ranked(&mut buf, "Title", &entries, 0, 10, "unit").unwrap();
    // Should show 0.00% when total is zero
    assert!(buf.contains("0.00%"));
}

// -- format_frame --------------------------------------------------------

#[test]
fn format_frame_with_file_and_line() {
    assert_eq!(
        format_frame("my_fn", "src/main.rs", 42),
        "my_fn (src/main.rs:42)"
    );
}

#[test]
fn format_frame_with_file_only() {
    assert_eq!(
        format_frame("my_fn", "src/main.rs", 0),
        "my_fn (src/main.rs)"
    );
}

#[test]
fn format_frame_without_file() {
    assert_eq!(format_frame("my_fn", "", 10), "my_fn");
}

#[test]
fn format_frame_bare_name() {
    assert_eq!(format_frame("my_fn", "", 0), "my_fn");
}

// -- analyse with source locations ---------------------------------------

#[test]
fn analyse_includes_source_locations() {
    // string_table: [0]="" [1]="cpu" [2]="ns" [3]="leaf_fn"
    //               [4]="parent_fn" [5]="src/hot.rs" [6]="src/caller.rs"
    let profile = make_profile(
        vec![
            "",
            "cpu",
            "ns",
            "leaf_fn",
            "parent_fn",
            "src/hot.rs",
            "src/caller.rs",
        ],
        vec![value_type(1, 2)],
        vec![
            Function {
                id: 1,
                name: 3,
                system_name: 0,
                filename: 5, // src/hot.rs
                start_line: 0,
            },
            Function {
                id: 2,
                name: 4,
                system_name: 0,
                filename: 6, // src/caller.rs
                start_line: 0,
            },
        ],
        vec![
            Location {
                id: 100,
                address: 0x1000,
                line: vec![Line {
                    function_id: 1,
                    line: 42,
                }],
                ..Default::default()
            },
            Location {
                id: 200,
                address: 0x2000,
                line: vec![Line {
                    function_id: 2,
                    line: 10,
                }],
                ..Default::default()
            },
        ],
        vec![Sample {
            location_id: vec![100, 200],
            value: vec![50],
            label: vec![],
        }],
    );

    let result = analyse(&profile).unwrap();

    // Flat: leaf should include source location
    assert_eq!(result.flat.len(), 1);
    assert_eq!(result.flat[0].name, "leaf_fn (src/hot.rs:42)");

    // Cumulative: both should include source locations
    let cum_names: Vec<&str> = result.cumulative.iter().map(|e| e.name.as_str()).collect();
    assert!(cum_names.contains(&"leaf_fn (src/hot.rs:42)"));
    assert!(cum_names.contains(&"parent_fn (src/caller.rs:10)"));
}

// -- AnalysisError -------------------------------------------------------

#[test]
fn analysis_error_display() {
    assert_eq!(
        AnalysisError::NoSampleTypes.to_string(),
        "profile does not contain sample types"
    );
    assert_eq!(
        AnalysisError::NoPositiveSamples.to_string(),
        "profile contains no positive samples"
    );
}
