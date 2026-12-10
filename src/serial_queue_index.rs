use core::ops::Range;

#[path = "serial_queue_index_inner.rs"]
mod serial_queue_index_inner;

/// # 用途
/// 排队任务的档位倍率，不表示严格执行顺序。
/// 仅影响排队后的选择；并发档位的有效权重是数量提示乘以本档权重。
/// 快速交接不比较档位，低权重任务也可能先于已排队的高权重任务执行。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskWeight {
    /// 最高档，单位提示权重为 10000。
    Highest = 10_000,
    /// 高档，单位提示权重为 1000。
    High = 1_000,
    /// 中档，单位提示权重为 100。
    Middle = 100,
    /// 低档，单位提示权重为 10。
    Low = 10,
    /// 最低档，单位提示权重为 1。
    Lowest = 1,
}

impl TaskWeight {
    /// # 用途
    /// 返回当前档的串行队列数，最低至最高依次为 3、4、7、4、3。
    pub const fn serial_queue_count(self) -> usize {
        self.serial_queue_count_inner()
    }
}

/// # 用途
/// 标识一条固定的串行队列；可复制并重复用于提交。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SerialQueueIndex(
    /// 全局索引，始终在 0..21 内。
    u8,
);

impl SerialQueueIndex {
    /// # 用途
    /// 按全局索引构造。index 在 0..21 时返回索引，否则返回 None；无副作用。
    pub const fn new(index: usize) -> Option<Self> {
        Self::new_inner(index)
    }

    /// # 用途
    /// 返回 0..21 内的全局索引，可用于读取分队列长度估计。
    pub const fn get(self) -> usize {
        self.get_inner()
    }

    /// # 用途
    /// 按 weight 档位和从零开始的档内序号 slot 构造。slot 越界返回 None；无副作用。
    pub const fn from_weight(weight: TaskWeight, slot: usize) -> Option<Self> {
        Self::from_weight_inner(weight, slot)
    }

    /// # 用途
    /// 返回当前串行队列固定的权重档位。
    pub const fn weight(self) -> TaskWeight {
        self.weight_inner()
    }

    /// # 用途
    /// 返回 weight 档的全局索引半开范围。最低至最高依次为 0..3、3..7、7..14、14..18、18..21。
    pub const fn range_for_weight(weight: TaskWeight) -> Range<usize> {
        Self::range_for_weight_inner(weight)
    }

    /// # 用途
    /// 将任意 key（例如线程 ID）映射到 weight 档：该档起点加上 key 对队列数的余数。
    /// 同档同 key 结果固定；不同 key 可碰撞，调用方仍须保证对同队列的提交不重叠。
    /// 同一业务组若需保持顺序，须固定档位和业务键；换档会换队列。
    #[inline]
    pub const fn from_weight_key(weight: TaskWeight, key: u32) -> Self {
        // 设计已确认：每档分支用固定槽数 3、4 或 7 取余，与范围查询共用起点和槽数。
        Self::from_weight_key_inner(weight, key)
    }
}
