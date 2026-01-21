/// Access pattern analysis types (stub module)

#[derive(Debug, Clone)]
pub enum KeyDistribution {
    Uniform,
    Zipfian { skew: f64 },
    Temporal { decay: f64 },
    Sequential,
}

pub struct KeyGenerator {
    distribution: KeyDistribution,
    dataset_size: usize,
    current: usize,
}

impl KeyGenerator {
    pub fn new(distribution: KeyDistribution, dataset_size: usize) -> Self {
        Self {
            distribution,
            dataset_size,
            current: 0,
        }
    }

    pub fn next_key<R: rand::Rng>(&mut self, rng: &mut R) -> String {
        let idx = match &self.distribution {
            KeyDistribution::Sequential => {
                self.current = (self.current + 1) % self.dataset_size;
                self.current
            }
            KeyDistribution::Uniform => rng.gen_range(0..self.dataset_size),
            KeyDistribution::Zipfian { .. } => {
                // Simplified zipfian - biased toward lower indices
                let r: f64 = rng.gen();
                ((r.powf(2.0)) * self.dataset_size as f64) as usize
            }
            KeyDistribution::Temporal { .. } => {
                // Simplified temporal - recent keys more likely
                let r: f64 = rng.gen();
                ((r.powf(0.5)) * self.dataset_size as f64) as usize
            }
        };
        format!("key_{}", idx.min(self.dataset_size - 1))
    }
}

pub struct AccessAnalyzer {
    access_counts: Vec<u64>,
    total_accesses: u64,
}

impl AccessAnalyzer {
    pub fn new(dataset_size: usize, _expected_ops: usize) -> Self {
        Self {
            access_counts: vec![0; dataset_size],
            total_accesses: 0,
        }
    }

    pub fn record_access(&mut self, key: impl AsRef<str>) {
        let key = key.as_ref();
        if let Some(idx) = key.strip_prefix("key_").and_then(|s| s.parse::<usize>().ok()) {
            if idx < self.access_counts.len() {
                self.access_counts[idx] += 1;
                self.total_accesses += 1;
            }
        }
    }

    pub fn working_set_size(&self, coverage: f64) -> usize {
        let mut sorted: Vec<_> = self.access_counts.iter().copied().collect();
        sorted.sort_by(|a, b| b.cmp(a));

        let target = (self.total_accesses as f64 * coverage) as u64;
        let mut cumulative = 0u64;
        let mut count = 0;

        for &accesses in &sorted {
            cumulative += accesses;
            count += 1;
            if cumulative >= target {
                break;
            }
        }
        count
    }

    pub fn recommended_cache_bytes(&self, target_hit_rate: f64, entry_size: usize) -> usize {
        let working_set = self.working_set_size(target_hit_rate);
        working_set * entry_size
    }

    pub fn recommend_cache_size(&self, entry_size: usize, target_hit_rate: f64) -> CacheRecommendation {
        let working_set = self.working_set_size(target_hit_rate);
        let recommended_bytes = working_set * entry_size;
        CacheRecommendation {
            working_set_keys: working_set,
            recommended_bytes,
            target_hit_rate,
        }
    }
}

#[derive(Debug)]
pub struct CacheRecommendation {
    pub working_set_keys: usize,
    pub recommended_bytes: usize,
    pub target_hit_rate: f64,
}

impl CacheRecommendation {
    pub fn print_report(&self) {
        println!("\n=== Cache Recommendation ===");
        println!("Target hit rate: {:.0}%", self.target_hit_rate * 100.0);
        println!("Working set size: {} keys", self.working_set_keys);
        println!("Recommended cache: {:.1} MB ({} bytes)",
            self.recommended_bytes as f64 / 1_048_576.0,
            self.recommended_bytes);
    }
}
