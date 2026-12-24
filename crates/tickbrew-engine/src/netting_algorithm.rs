//! Releases are queued for the node driver; planning never runs on the message bus.
use nautilus_common::actor::DataActor;
use nautilus_model::{
    identifiers::ClientOrderId,
    orders::{Order, OrderAny},
};
use nautilus_trading::algorithm::{ExecutionAlgorithmConfig, ExecutionAlgorithmCore};
use std::{cell::RefCell, collections::VecDeque, rc::Rc};

pub type Releases = Rc<RefCell<VecDeque<ClientOrderId>>>;

#[derive(Debug)]
pub struct NettingAlgorithm {
    core: ExecutionAlgorithmCore,
    releases: Releases,
    wake: Rc<tokio::sync::Notify>,
}
impl NettingAlgorithm {
    pub fn new(releases: Releases, wake: Rc<tokio::sync::Notify>) -> Self {
        Self {
            core: ExecutionAlgorithmCore::new(ExecutionAlgorithmConfig {
                exec_algorithm_id: Some(crate::node::NETTING_ALGORITHM_ID.into()),
                ..Default::default()
            }),
            releases,
            wake,
        }
    }
}
impl DataActor for NettingAlgorithm {}
nautilus_trading::nautilus_execution_algorithm!(NettingAlgorithm, {
    fn on_order(&mut self, order: OrderAny) -> anyhow::Result<()> {
        self.releases
            .borrow_mut()
            .push_back(order.client_order_id());
        self.wake.notify_one();
        Ok(())
    }
});
