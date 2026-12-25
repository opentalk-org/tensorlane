//! Automatic collection: which outputs a policy withdraws, when and why.
use tl_core::Result;

/// Bound of one automatic planning page.
pub const PLAN_PAGE: usize = 128;

/// The owner streams unique, exclusively owned generations in ascending
/// break-even order. Missing cost evidence can never satisfy a price rule.
pub fn select_candidate(
    policy: &tl_run::GcPolicy,
    item: &tl_run::GcCandidate,
    now: u64,
    remaining: u64,
) -> (bool, &'static str) {
    use tl_run::Eviction;
    let age = now.saturating_sub(item.last_seen);
    if item.bytes == 0 || age < policy.grace_s().max(policy.keep_history) {
        return (false, "history or grace period");
    }
    match policy.eviction {
        Eviction::Manual => (false, "manual"),
        Eviction::Ttl { seconds } => (age >= seconds, "ttl"),
        _ if item.break_even_days.is_none() => (false, "missing cost estimate"),
        Eviction::Budget { max_bytes, .. } if remaining > max_bytes => (true, "storage budget"),
        Eviction::BreakEven { min_days } | Eviction::Budget { min_break_even_days: min_days, .. } => {
            (item.break_even_days.is_some_and(|days| days < min_days), "break-even threshold")
        }
    }
}

/// The earliest time `item` can leave the history and grace protection of
/// [`select`], and a TTL when the policy has one. Price rules add no time
/// bound: they depend on cost evidence, not age.
pub fn eligible_at(policy: &tl_run::GcPolicy, item: &tl_run::GcCandidate) -> u64 {
    let mut floor = policy.grace_s().max(policy.keep_history);
    if let tl_run::Eviction::Ttl { seconds } = policy.eviction {
        floor = floor.max(seconds);
    }
    item.last_seen.saturating_add(floor)
}

/// Plan one page of the owner's inventory, which streams unique generations
/// in ascending break-even order. `remaining` is the stored total before this
/// page. Each selection lowers it, so a budget stops once it is satisfied.
pub fn plan_automatic_page(
    policy: &tl_run::GcPolicy,
    now: u64,
    mut remaining: u64,
    page: &[tl_run::GcCandidate],
) -> Result<Vec<(bool, &'static str)>> {
    if page.len() > PLAN_PAGE {
        return Err(tl_core::invalid("oversized collection page"));
    }
    let mut decisions: Vec<(bool, &'static str)> = Vec::with_capacity(page.len());
    for (i, item) in page.iter().enumerate() {
        // Part of a shared table frees nothing, so its outputs share a decision
        // even when a budget is met between them.
        let (selected, reason) = match i.checked_sub(1) {
            Some(last) if page[last].together > 1 => decisions[last],
            _ => select_candidate(policy, item, now, remaining),
        };
        if selected {
            remaining = remaining.checked_sub(item.bytes).ok_or(tl_core::Error::PlanStale)?;
        }
        decisions.push((selected, reason));
    }
    Ok(decisions)
}

/// The recorded reason of an eviction for a planner reason that selected an
/// output. Only the selecting rules of [`select`] can withdraw, so any other
/// reason is an error.
pub fn eviction_reason(reason: &str) -> Result<&'static str> {
    match reason {
        "ttl" => Ok("ttl"),
        "break-even threshold" => Ok("break_even"),
        "storage budget" => Ok("budget"),
        other => Err(tl_core::invalid(format!("GC selected an output for an unknown reason: {other}"))),
    }
}
