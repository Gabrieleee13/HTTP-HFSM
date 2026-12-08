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
    const _ASSERT_NON_ZERO_CAPACITY: () = assert!(
        N >= 1,
        "Il parametro di capacità N della coda FIFO deve soddisfare N >= 1"
    );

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

    pub fn enqueue(&mut self, item: T) -> Result<EnqueueOutcome, QueueError> {
        if self.inner.len() >= N {
            return Err(QueueError::CapacityExceeded);
        }
        self.inner.push_back(item);
        if self.inner.len() == N {
            Ok(EnqueueOutcome::CapacityReached)
        } else {
            Ok(EnqueueOutcome::HasRemainingCapacity)
        }
    }

    pub fn dequeue(&mut self) -> Result<T, QueueError> {
        self.inner.pop_front().ok_or(QueueError::EmptyQueue)
    }

    pub fn iter_mut(&mut self) -> impl Iterator<Item = &mut T> {
        self.inner.iter_mut()
    }
}

impl<T, const N: usize> Default for BoundedFifoQueue<T, N> {
    fn default() -> Self {
        Self::new()
    }
}
