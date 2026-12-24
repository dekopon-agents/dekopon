#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Cost {
    nanodollars: u64,
}

impl Cost {
    const PER_DOLLAR: f64 = 1e9;

    #[must_use]
    pub fn from_dollars(dollars: f64) -> Option<Self> {
        (dollars.is_finite() && dollars >= 0.0).then(|| Self {
            nanodollars: (dollars * Self::PER_DOLLAR).round() as u64,
        })
    }

    #[must_use]
    pub fn dollars(self) -> f64 {
        self.nanodollars as f64 / Self::PER_DOLLAR
    }

    #[must_use]
    pub const fn saturating_add(self, other: Self) -> Self {
        Self {
            nanodollars: self.nanodollars.saturating_add(other.nanodollars),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ModelUsage {
    pub input_tokens: Option<u64>,
    pub cached_input_tokens: Option<u64>,
    pub cache_write_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub reasoning_output_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
    pub cost: Option<Cost>,
}

impl ModelUsage {
    #[must_use]
    pub fn merged(self, later: Self) -> Self {
        Self {
            input_tokens: later.input_tokens.or(self.input_tokens),
            cached_input_tokens: later.cached_input_tokens.or(self.cached_input_tokens),
            cache_write_tokens: later.cache_write_tokens.or(self.cache_write_tokens),
            output_tokens: later.output_tokens.or(self.output_tokens),
            reasoning_output_tokens: later
                .reasoning_output_tokens
                .or(self.reasoning_output_tokens),
            total_tokens: later.total_tokens.or(self.total_tokens),
            cost: later.cost.or(self.cost),
        }
    }
}
