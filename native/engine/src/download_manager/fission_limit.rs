pub(super) fn exceeds_limit(sizes: impl IntoIterator<Item = Option<i64>>, limit: i64) -> bool {
    if limit < 0 {
        return true;
    }

    // 先比较再扣减剩余额度，即使实际总量超过 i64::MAX 也无需累加。
    let mut remaining = limit;
    for size in sizes {
        let bytes = size.unwrap_or_default().max(0);
        if bytes > remaining {
            return true;
        }
        remaining -= bytes;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::exceeds_limit;

    #[test]
    fn unknown_and_negative_sizes_neither_spend_nor_restore_bytes() {
        assert!(!exceeds_limit([], 0));
        assert!(!exceeds_limit([None, Some(i64::MIN), Some(0)], 0));
        let sizes = [Some(4), None, Some(-2), Some(6)];
        assert!(!exceeds_limit(sizes, 10));
        assert!(exceeds_limit(sizes, 9));
    }

    #[test]
    fn compares_mathematical_sum_at_i64_max() {
        let half = 1_i64 << 62;
        assert!(!exceeds_limit([Some(half), Some(half - 1)], i64::MAX));
        assert!(exceeds_limit([Some(half), Some(half)], i64::MAX));
        assert!(exceeds_limit([Some(i64::MAX), Some(1)], i64::MAX));
    }

    #[test]
    fn stops_consuming_at_first_excess_not_at_equality() {
        let mut sizes = [Some(5), None, Some(1), Some(7)].into_iter();
        assert!(exceeds_limit(&mut sizes, 5));
        assert_eq!(sizes.next(), Some(Some(7)));
    }

    #[test]
    fn empty_prefix_already_exceeds_negative_limit() {
        let mut sizes = [Some(1)].into_iter();
        assert!(exceeds_limit(&mut sizes, i64::MIN));
        assert_eq!(sizes.next(), Some(Some(1)));
    }
}
