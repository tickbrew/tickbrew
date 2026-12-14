//! Opt-in frame statistics (`TICKBREW_EGUI_STATS=1`). A pure aggregator: feed it one sample per frame and it says
//! when a one-second report line is due. It never requests repaints, so it measures the natural repaint rate.

/// Whether `TICKBREW_EGUI_STATS=1` is set. Read once; callers cache the result.
pub fn enabled_from_env() -> bool {
    std::env::var("TICKBREW_EGUI_STATS").is_ok_and(|v| v == "1")
}

#[derive(Debug, Default)]
pub struct FrameStats {
    enabled: bool,
    window_start: Option<f64>,
    frames: u64,
    cpu_sum: f64,
    cpu_count: u64,
    cpu_max: f64,
}

impl FrameStats {
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled,
            ..Self::default()
        }
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// Record one frame at `now` (seconds, monotonic) with its CPU time in seconds, if known. Returns the report
    /// line when at least one second has passed since the window opened; the line covers the whole elapsed time.
    pub fn frame(&mut self, now: f64, cpu: Option<f32>) -> Option<String> {
        if !self.enabled {
            return None;
        }
        let start = *self.window_start.get_or_insert(now);
        self.frames += 1;
        if let Some(cpu) = cpu {
            let ms = f64::from(cpu) * 1000.0;
            self.cpu_sum += ms;
            self.cpu_count += 1;
            self.cpu_max = self.cpu_max.max(ms);
        }
        let elapsed = now - start;
        if elapsed < 1.0 {
            return None;
        }
        let cpu_part = if self.cpu_count == 0 {
            "cpu_ms_mean=- cpu_ms_max=-".to_string()
        } else {
            format!(
                "cpu_ms_mean={:.2} cpu_ms_max={:.2}",
                self.cpu_sum / self.cpu_count as f64,
                self.cpu_max
            )
        };
        let line = format!(
            "stats frames={} fps={:.1} {cpu_part}",
            self.frames,
            self.frames as f64 / elapsed
        );
        self.window_start = Some(now);
        self.frames = 0;
        self.cpu_sum = 0.0;
        self.cpu_count = 0;
        self.cpu_max = 0.0;
        Some(line)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn window_boundary_emits_one_line() {
        let mut s = FrameStats::new(true);
        assert_eq!(s.frame(10.0, Some(0.002)), None);
        assert_eq!(s.frame(10.5, Some(0.004)), None);
        let line = s.frame(11.0, Some(0.006)).expect("line due");
        assert_eq!(line, "stats frames=3 fps=3.0 cpu_ms_mean=4.00 cpu_ms_max=6.00");
        // The next window starts at the emission time.
        assert_eq!(s.frame(11.5, Some(0.001)), None);
    }

    #[test]
    fn none_samples_are_skipped() {
        let mut s = FrameStats::new(true);
        s.frame(0.0, None);
        s.frame(0.5, Some(0.002));
        let line = s.frame(1.0, None).unwrap();
        assert_eq!(line, "stats frames=3 fps=3.0 cpu_ms_mean=2.00 cpu_ms_max=2.00");
    }

    #[test]
    fn all_none_window_prints_dash() {
        let mut s = FrameStats::new(true);
        s.frame(0.0, None);
        let line = s.frame(1.0, None).unwrap();
        assert_eq!(line, "stats frames=2 fps=2.0 cpu_ms_mean=- cpu_ms_max=-");
    }

    #[test]
    fn gap_yields_one_line_covering_the_gap() {
        let mut s = FrameStats::new(true);
        s.frame(0.0, Some(0.001));
        let line = s.frame(4.0, Some(0.003)).unwrap();
        assert_eq!(line, "stats frames=2 fps=0.5 cpu_ms_mean=2.00 cpu_ms_max=3.00");
        assert_eq!(s.frame(4.1, None), None);
    }

    #[test]
    fn disabled_never_emits() {
        let mut s = FrameStats::new(false);
        for i in 0..10 {
            assert_eq!(s.frame(f64::from(i), Some(0.001)), None);
        }
    }
}
