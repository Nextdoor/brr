use metrics::{counter, describe_counter, describe_histogram, histogram, Counter, Histogram};

use crate::metric_enum;

metric_enum! {
    pub enum StallCause {
        CpuWait => "cpu_wait",
        Running => "running",
        Blocked => "blocked",
    }
}

#[derive(Clone)]
pub struct StallMetrics {
    stalls: Counter,
    duration: Histogram,
    classified: [Counter; StallCause::COUNT],
}

impl StallMetrics {
    pub fn new() -> Self {
        Self {
            stalls: counter!("data_plane.stalls"),
            duration: histogram!("data_plane.stall_duration_seconds"),
            classified: StallCause::LABELS
                .map(|cause| counter!("data_plane.classified_stalls", "cause" => cause)),
        }
    }

    pub fn record_stall(&self, seconds: f64) {
        self.stalls.increment(1);
        self.duration.record(seconds);
    }

    pub fn record_cause(&self, cause: StallCause) {
        self.classified[cause as usize].increment(1);
    }
}

impl Default for StallMetrics {
    fn default() -> Self {
        Self::new()
    }
}

pub fn describe() {
    describe_counter!(
        "data_plane.stalls",
        "Data-plane threads whose executor ran a due timer later than the stall threshold, counted by the thread itself when it resumes"
    );
    describe_histogram!(
        "data_plane.stall_duration_seconds",
        "How long each data-plane stall lasted"
    );
    describe_counter!(
        "data_plane.classified_stalls",
        "Data-plane stalls the stall watch caught while they were open, by what the thread did with the time (cause label)"
    );
}

#[cfg(test)]
mod tests;
