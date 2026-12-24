use std::time::Instant;

pub struct RateLimiter {
    capacity: f64,
    tokens: f64,
    refill_per_sec: f64,
    last_refill: Instant,
}

impl RateLimiter {
    pub fn new(capacity: f64, refill_per_sec: f64) -> Self {
        Self {
            capacity,
            tokens: capacity,
            refill_per_sec,
            last_refill: Instant::now(),
        }
    }

    pub fn allow(&mut self) -> bool {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_refill).as_secs_f64();
        self.last_refill = now;

        self.tokens = (self.tokens + elapsed * self.refill_per_sec).min(self.capacity);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

pub struct ConnectionLimiters {
    pub progress: RateLimiter,
    pub draft: RateLimiter,
    pub chat: RateLimiter,
    pub run: RateLimiter,
    pub submit: RateLimiter,
    pub ping: RateLimiter,
    pub control: RateLimiter,
}

impl ConnectionLimiters {
    pub fn new() -> Self {
        Self {
            progress: RateLimiter::new(6.0, 25.0),
            draft: RateLimiter::new(2.0, 1.0),
            chat: RateLimiter::new(3.0, 1.0),
            run: RateLimiter::new(3.0, 1.0),
            submit: RateLimiter::new(2.0, 0.5),
            ping: RateLimiter::new(2.0, 1.0),
            control: RateLimiter::new(5.0, 3.0),
        }
    }
}
