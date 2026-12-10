use pi_task_pool::{SerialQueueIndex, TaskWeight};

#[test]
fn weight_ranges_cover_each_queue_once_and_keys_wrap_within_their_tier() {
    const HIGH_RANGE: std::ops::Range<usize> = SerialQueueIndex::range_for_weight(TaskWeight::High);
    const HIGH_KEY: SerialQueueIndex = SerialQueueIndex::from_weight_key(TaskWeight::High, 5);
    assert_eq!(HIGH_RANGE, 14..18);
    assert_eq!(HIGH_KEY.get(), 15);

    for (weight, range) in [
        (TaskWeight::Lowest, 0..3),
        (TaskWeight::Low, 3..7),
        (TaskWeight::Middle, 7..14),
        (TaskWeight::High, 14..18),
        (TaskWeight::Highest, 18..21),
    ] {
        let count = range.len();
        assert_eq!(weight.serial_queue_count(), count);
        assert_eq!(SerialQueueIndex::range_for_weight(weight), range);
        for (slot, global) in range.clone().enumerate() {
            let index = SerialQueueIndex::new(global).unwrap();
            assert_eq!(index.weight(), weight);
            assert_eq!(SerialQueueIndex::from_weight(weight, slot), Some(index));
            assert_eq!(SerialQueueIndex::from_weight_key(weight, slot as u32), index);
            assert_eq!(SerialQueueIndex::from_weight_key(weight, (count + slot) as u32), index);
        }
        assert_eq!(SerialQueueIndex::from_weight(weight, count), None);
        assert_eq!(SerialQueueIndex::from_weight(weight, usize::MAX), None);
        assert_eq!(
            SerialQueueIndex::from_weight_key(weight, u32::MAX).get(),
            range.start + (u32::MAX % count as u32) as usize,
        );
    }
    assert_eq!(SerialQueueIndex::new(21), None);
}
