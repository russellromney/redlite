/// Matrix benchmark types (stub module)

use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MatrixSpec {
    pub configurations: Vec<MatrixConfiguration>,
    pub scenarios: Vec<String>,
    pub iterations: usize,
    pub dataset_size: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MatrixConfiguration {
    pub name: String,
    pub params: HashMap<String, serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MatrixReport {
    pub configurations: Vec<String>,
    pub scenarios: Vec<String>,
    pub results: Vec<MatrixResult>,
    pub total_duration_secs: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MatrixResult {
    pub configuration: String,
    pub scenario: String,
    pub throughput: f64,
    pub p50_latency_us: f64,
    pub p99_latency_us: f64,
}

impl MatrixReport {
    pub fn to_markdown(&self) -> String {
        let mut output = String::new();
        output.push_str("# Matrix Benchmark Report\n\n");
        output.push_str(&format!("Total duration: {:.1}s\n\n", self.total_duration_secs));

        output.push_str("| Configuration | Scenario | Throughput | P50 (µs) | P99 (µs) |\n");
        output.push_str("|--------------|----------|------------|----------|----------|\n");

        for result in &self.results {
            output.push_str(&format!(
                "| {} | {} | {:.0} | {:.1} | {:.1} |\n",
                result.configuration,
                result.scenario,
                result.throughput,
                result.p50_latency_us,
                result.p99_latency_us
            ));
        }

        output
    }
}

pub fn load_matrix_spec(path: &str) -> Result<MatrixSpec> {
    let content = std::fs::read_to_string(path)?;
    let spec: MatrixSpec = serde_yaml::from_str(&content)?;
    Ok(spec)
}

pub struct MatrixRunner {
    spec: MatrixSpec,
    _scenario_file: String,
}

impl MatrixRunner {
    pub fn new(spec: MatrixSpec, scenario_file: String) -> Self {
        Self {
            spec,
            _scenario_file: scenario_file,
        }
    }

    pub async fn run(&self, _verbose: bool) -> Result<MatrixReport> {
        let start = std::time::Instant::now();

        // Stub implementation - returns empty report
        let report = MatrixReport {
            configurations: self.spec.configurations.iter().map(|c| c.name.clone()).collect(),
            scenarios: self.spec.scenarios.clone(),
            results: Vec::new(),
            total_duration_secs: start.elapsed().as_secs_f64(),
        };

        Ok(report)
    }
}
