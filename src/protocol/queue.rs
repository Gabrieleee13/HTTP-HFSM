use std::collections::VecDeque;
pub enum EnqueueOutcome {
    HasRemainingCapacity,
    CapacityReached,
}

#[derive(Debug, PartialEq, Eq)]
pub enum QueueError {
    CapacityExceeded,
    EmptyQueue,
}

pub struct BoundedFifoQueue<T, const N: usize> {
    inner: VecDeque<T>,
}

impl<T, const N: usize> BoundedFifoQueue<T, N> {

    const _ASSERT_NON_ZERO_CAPACITY: () = assert!(N >= 1, "Il parametro di capacità N della coda FIFO deve soddisfare N >= 1");

    pub fn new() -> Self {
        let () = Self::_ASSERT_NON_ZERO_CAPACITY;
        Self {
            inner: VecDeque::with_capacity(N),
        }
    }

    #[inline]
    pub fn len(&self) -> usize { 
        self.inner.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    #[inline]
    pub fn is_full(&self) -> bool {
        self.inner.len() == N
    }

        #[inline]
    pub fn head(&self) -> Option<&T> {
        self.inner.front()
    }
}