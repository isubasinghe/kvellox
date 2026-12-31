use crate::runtime::futures::SlotReadFuture;
pub struct Driver {
}

impl Driver {

    pub fn new() -> Self {
        todo!()
    }

    fn read_slot_256(&mut self) -> SlotReadFuture<256>{
        todo!()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    async fn slot_read() {
        let mut d = Driver{};
        let x = d.read_slot_256().await;
    }
}
