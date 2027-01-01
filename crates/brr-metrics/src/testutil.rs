//! Capture what a test records through the `metrics` facade, as exact series.
//!
//! `metrics_util`'s `DebuggingRecorder` is not used here because it keeps
//! histograms in a crossbeam-epoch collector, which Miri rejects and which
//! produces false reports under TSan (see docs/development/tsan.md).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use metrics::{
    Counter, CounterFn, Gauge, GaugeFn, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder,
    SharedString, Unit,
};
use metrics_util::MetricKind;

use crate::recorder::histogram::{bucket_index, bucket_representative};

/// A metric's type and current value. A histogram keeps every sample in order.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Value {
    Counter(u64),
    Gauge(f64),
    Histogram(Vec<f64>),
}

struct Cell(Mutex<Value>);

impl Cell {
    fn add_to_gauge(&self, delta: f64) {
        match &mut *self.0.lock().unwrap() {
            Value::Gauge(value) => *value += delta,
            other => panic!("gauge operation on {other:?}"),
        }
    }
}

impl CounterFn for Cell {
    fn increment(&self, delta: u64) {
        match &mut *self.0.lock().unwrap() {
            Value::Counter(value) => *value += delta,
            other => panic!("counter operation on {other:?}"),
        }
    }
    fn absolute(&self, _: u64) {
        unimplemented!("brr-metrics only increments counters");
    }
}

impl GaugeFn for Cell {
    fn increment(&self, delta: f64) {
        self.add_to_gauge(delta);
    }
    fn decrement(&self, delta: f64) {
        self.add_to_gauge(-delta);
    }
    fn set(&self, value: f64) {
        *self.0.lock().unwrap() = Value::Gauge(value);
    }
}

impl HistogramFn for Cell {
    fn record(&self, sample: f64) {
        match &mut *self.0.lock().unwrap() {
            Value::Histogram(samples) => samples.push(sample),
            other => panic!("histogram operation on {other:?}"),
        }
    }
}

/// Every registered series, as `name{label=value,…}` with the labels sorted,
/// and its value. One that was never recorded is present at zero.
pub(crate) type Series = BTreeMap<String, Value>;

/// The unit and text of every described metric, by type and name.
pub(crate) type Descriptions = BTreeMap<(MetricKind, String), (Option<Unit>, String)>;

#[derive(Default)]
pub(crate) struct TestRecorder {
    series: Mutex<BTreeMap<String, Arc<Cell>>>,
    descriptions: Mutex<Descriptions>,
}

impl TestRecorder {
    pub(crate) fn series(&self) -> Series {
        let series = self.series.lock().unwrap();
        series
            .iter()
            .map(|(name, cell)| (name.clone(), cell.0.lock().unwrap().clone()))
            .collect()
    }

    pub(crate) fn descriptions(&self) -> Descriptions {
        self.descriptions.lock().unwrap().clone()
    }

    fn register(&self, key: &Key, zero: Value) -> Arc<Cell> {
        let mut labels: Vec<_> = key
            .labels()
            .map(|l| format!("{}={}", l.key(), l.value()))
            .collect();
        labels.sort();
        let name = format!("{}{{{}}}", key.name(), labels.join(","));
        let kind = std::mem::discriminant(&zero);
        let mut series = self.series.lock().unwrap();
        let cell = series
            .entry(name)
            .or_insert_with(|| Arc::new(Cell(Mutex::new(zero))));
        assert_eq!(
            std::mem::discriminant(&*cell.0.lock().unwrap()),
            kind,
            "{key} is registered as two metric types"
        );
        Arc::clone(cell)
    }

    fn describe(&self, kind: MetricKind, name: &KeyName, unit: Option<Unit>, text: &str) {
        let previous = self
            .descriptions
            .lock()
            .unwrap()
            .insert((kind, name.as_str().into()), (unit, text.into()));
        assert_eq!(previous, None, "{name:?} is described twice");
    }
}

impl Recorder for TestRecorder {
    fn describe_counter(&self, name: KeyName, unit: Option<Unit>, text: SharedString) {
        self.describe(MetricKind::Counter, &name, unit, &text);
    }
    fn describe_gauge(&self, name: KeyName, unit: Option<Unit>, text: SharedString) {
        self.describe(MetricKind::Gauge, &name, unit, &text);
    }
    fn describe_histogram(&self, name: KeyName, unit: Option<Unit>, text: SharedString) {
        self.describe(MetricKind::Histogram, &name, unit, &text);
    }
    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        Counter::from_arc(self.register(key, Value::Counter(0)))
    }
    fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
        Gauge::from_arc(self.register(key, Value::Gauge(0.0)))
    }
    fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
        Histogram::from_arc(self.register(key, Value::Histogram(Vec::new())))
    }
}

/// Run `f` with a recorder of its own and return every series it registered.
/// Other threads and the process-global recorder are unaffected.
pub(crate) fn capture(f: impl FnOnce()) -> Series {
    let recorder = TestRecorder::default();
    metrics::with_local_recorder(&recorder, f);
    recorder.series()
}

/// Build the expected [`Series`] from literals.
pub(crate) fn series<S: Into<String>>(expected: impl IntoIterator<Item = (S, Value)>) -> Series {
    expected.into_iter().map(|(k, v)| (k.into(), v)).collect()
}

pub(crate) fn counter(value: u64) -> Value {
    Value::Counter(value)
}

pub(crate) fn gauge(value: f64) -> Value {
    Value::Gauge(value)
}

pub(crate) fn histogram(samples: &[f64]) -> Value {
    Value::Histogram(samples.to_vec())
}

/// The gauge family for a histogram that saw only `value` (`0.0`: nothing
/// published). `labels` is the text between the braces.
pub(crate) fn family(base: &str, labels: &str, value: f64) -> Vec<(String, Value)> {
    let published = if value == 0.0 {
        0.0
    } else {
        bucket_representative(bucket_index(value))
    };
    ["p50", "p90", "p95", "p99", "p999", "avg", "max"]
        .iter()
        .map(|suffix| (format!("{base}.{suffix}{{{labels}}}"), gauge(published)))
        .collect()
}
