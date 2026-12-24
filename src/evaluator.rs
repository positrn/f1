use std::time::Instant;

use crate::protocol::ChallengeView;

#[derive(Debug, Clone)]
pub struct Challenge {
    pub id: String,
    pub title: String,
    pub description: String,
    pub language: String,
    pub starter_code: String,
    pub example: String,
    pub test_count: usize,
    pub mock_keywords: Vec<&'static str>,
}

impl Challenge {
    pub fn to_view(&self) -> ChallengeView {
        ChallengeView {
            id: self.id.clone(),
            title: self.title.clone(),
            description: self.description.clone(),
            language: self.language.clone(),
            starter_code: self.starter_code.clone(),
            example: self.example.clone(),
            test_count: self.test_count,
        }
    }
}

pub struct EvalResult {
    pub passed: usize,
    pub total: usize,
    pub message: String,
    pub eval_ms: u64,
}

pub fn builtin_challenges() -> Vec<Challenge> {
    vec![
        Challenge {
            id: "reverse_string".to_string(),
            title: "Reverse String".to_string(),
            description: "Write a function that returns the input string reversed.".to_string(),
            language: "rust".to_string(),
            starter_code: "fn reverse(s: &str) -> String {\n    // your code here\n}\n"
                .to_string(),
            example: "reverse(\"hello\") -> \"olleh\"".to_string(),
            test_count: 3,
            mock_keywords: vec!["chars", "rev", "collect"],
        },
        Challenge {
            id: "two_sum".to_string(),
            title: "Two Sum".to_string(),
            description: "Given a slice of integers and a target, return indices of two numbers that add up to target.".to_string(),
            language: "rust".to_string(),
            starter_code: "fn two_sum(nums: &[i32], target: i32) -> Option<(usize, usize)> {\n    // your code here\n}\n".to_string(),
            example: "two_sum(&[2, 7, 11, 15], 9) -> Some((0, 1))".to_string(),
            test_count: 3,
            mock_keywords: vec!["HashMap", "get", "insert"],
        },
        Challenge {
            id: "fizzbuzz".to_string(),
            title: "FizzBuzz".to_string(),
            description: "Return \"Fizz\" for multiples of 3, \"Buzz\" for 5, \"FizzBuzz\" for both, else the number.".to_string(),
            language: "rust".to_string(),
            starter_code: "fn fizzbuzz(n: u32) -> String {\n    // your code here\n}\n".to_string(),
            example: "fizzbuzz(15) -> \"FizzBuzz\"".to_string(),
            test_count: 3,
            mock_keywords: vec!["% 15", "% 3", "% 5"],
        },
    ]
}

/// Deterministic stub evaluator. Swap this out with a sandboxed runner
/// (Docker --network none, wasmtime, or nsjail) before running untrusted code.
pub fn evaluate_submission(challenge: &Challenge, code: &str) -> EvalResult {
    let started = Instant::now();
    let total = challenge.test_count;

    if code.contains("// PASS") {
        return EvalResult {
            passed: total,
            total,
            message: "All mock checks passed.".to_string(),
            eval_ms: started.elapsed().as_millis() as u64,
        };
    }

    let mut missing = Vec::new();
    let mut matched = 0usize;
    for kw in &challenge.mock_keywords {
        if code.contains(*kw) {
            matched += 1;
        } else {
            missing.push(*kw);
        }
    }
    let passed = matched.min(total);

    let message = if passed == total {
        "All mock checks passed.".to_string()
    } else {
        format!(
            "Passed {passed}/{total} checks (missing: {}; or add `// PASS`).",
            missing.join(", ")
        )
    };

    EvalResult {
        passed,
        total,
        message,
        eval_ms: started.elapsed().as_millis() as u64,
    }
}
