use super::{Range, SerialQueueIndex, TaskWeight};

// 档位起点由前一档的终点推导，范围与热路径的常量取余共用这份布局。
const LOWEST_COUNT: u32 = 3;
const LOW_COUNT: u32 = 4;
const MIDDLE_COUNT: u32 = 7;
const HIGH_COUNT: u32 = 4;
const HIGHEST_COUNT: u32 = 3;

const LOWEST_START: u32 = 0;
const LOW_START: u32 = LOWEST_START + LOWEST_COUNT;
const MIDDLE_START: u32 = LOW_START + LOW_COUNT;
const HIGH_START: u32 = MIDDLE_START + MIDDLE_COUNT;
const HIGHEST_START: u32 = HIGH_START + HIGH_COUNT;
const SERIAL_COUNT: u32 = HIGHEST_START + HIGHEST_COUNT;

const fn layout(weight: TaskWeight) -> (u32, u32) {
    match weight {
        TaskWeight::Lowest => (LOWEST_START, LOWEST_COUNT),
        TaskWeight::Low => (LOW_START, LOW_COUNT),
        TaskWeight::Middle => (MIDDLE_START, MIDDLE_COUNT),
        TaskWeight::High => (HIGH_START, HIGH_COUNT),
        TaskWeight::Highest => (HIGHEST_START, HIGHEST_COUNT),
    }
}

impl TaskWeight {
    pub(super) const fn serial_queue_count_inner(self) -> usize {
        layout(self).1 as usize
    }
}

impl SerialQueueIndex {
    pub(super) const fn new_inner(index: usize) -> Option<Self> {
        if index < SERIAL_COUNT as usize {
            Some(Self(index as u8))
        } else {
            None
        }
    }

    pub(super) const fn get_inner(self) -> usize {
        self.0 as usize
    }

    pub(super) const fn from_weight_inner(weight: TaskWeight, slot: usize) -> Option<Self> {
        let (start, count) = layout(weight);
        if slot < count as usize {
            Some(Self((start as usize + slot) as u8))
        } else {
            None
        }
    }

    pub(super) const fn weight_inner(self) -> TaskWeight {
        match self.0 as u32 {
            index if index < LOW_START => TaskWeight::Lowest,
            index if index < MIDDLE_START => TaskWeight::Low,
            index if index < HIGH_START => TaskWeight::Middle,
            index if index < HIGHEST_START => TaskWeight::High,
            _ => TaskWeight::Highest,
        }
    }

    pub(super) const fn range_for_weight_inner(weight: TaskWeight) -> Range<usize> {
        let (start, count) = layout(weight);
        start as usize..(start + count) as usize
    }

    #[inline]
    pub(super) const fn from_weight_key_inner(weight: TaskWeight, key: u32) -> Self {
        // 保持每个分支的除数为常量，便于优化器消除通用除法。
        let index = match weight {
            TaskWeight::Lowest => LOWEST_START + key % LOWEST_COUNT,
            TaskWeight::Low => LOW_START + key % LOW_COUNT,
            TaskWeight::Middle => MIDDLE_START + key % MIDDLE_COUNT,
            TaskWeight::High => HIGH_START + key % HIGH_COUNT,
            TaskWeight::Highest => HIGHEST_START + key % HIGHEST_COUNT,
        };
        Self(index as u8)
    }
}
