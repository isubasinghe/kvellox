use crate::storage::slab::{SlotReadAction, SlotWriteAction};

pub struct SlotReadFuture<const N: usize> {
}

impl<const N: usize> Future for SlotReadFuture<N> {
    type Output = SlotReadAction<N>;

    fn poll(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
       todo!() 
    }
}

pub struct SlotWriteFuture {
}
