use std::{sync::Arc, time::Duration};

use crate::runtime::driver::RequestHandler;

pub const PIPELINE_CAPACITY: usize = 4;

pub const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

pub fn build_application_handler() -> RequestHandler {

    Arc::new(|raw_request|{
        Box::pin(async move {
            todo!()
        })
    })

}