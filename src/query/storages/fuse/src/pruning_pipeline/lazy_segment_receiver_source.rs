// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::Arc;

use async_channel::Receiver;
use databend_common_catalog::runtime_filter_info::ReplayDecision;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::sources::AsyncSource;
use databend_common_pipeline::sources::AsyncSourcer;

use crate::SegmentLocation;
use crate::pruning_pipeline::LazySegmentMeta;
use crate::pruning_pipeline::SendPartState;

pub struct LazySegmentReceiverSource {
    pub meta_receiver: Receiver<SegmentLocation>,
    replay_decision: Option<tokio::sync::watch::Receiver<ReplayDecision>>,
    fallback: Option<Arc<SendPartState>>,
}

impl LazySegmentReceiverSource {
    pub fn create(
        ctx: Arc<dyn TableContext>,
        receiver: Receiver<SegmentLocation>,
        output_port: Arc<OutputPort>,
        replay_limit: Option<(
            tokio::sync::watch::Receiver<ReplayDecision>,
            Arc<SendPartState>,
        )>,
    ) -> Result<ProcessorPtr> {
        let (replay_decision, fallback) = replay_limit.unzip();
        AsyncSourcer::create(ctx.get_scan_progress(), output_port, Self {
            meta_receiver: receiver,
            replay_decision,
            fallback,
        })
    }
}

#[async_trait::async_trait]
impl AsyncSource for LazySegmentReceiverSource {
    const NAME: &'static str = "LazySegmentReceiverSource";
    const SKIP_EMPTY_DATA_BLOCK: bool = false;

    #[async_backtrace::framed]
    async fn generate(&mut self) -> Result<Option<DataBlock>> {
        // Replayed blocks can satisfy LIMIT before any fresh segment survives pruning.
        // In that case don't keep fetching segment metadata just to notify the sink.
        // A disconnected controller is not evidence of coverage.
        if let Some(state) = &self.fallback {
            if let Some(mut decision) = self.replay_decision.take()
                && decision
                    .wait_for(|state| *state != ReplayDecision::Pending)
                    .await
                    .is_ok_and(|value| *value == ReplayDecision::Satisfied)
            {
                state.mark_incomplete();
                return Ok(None);
            }
            if state.stop_finished_fallback() {
                return Ok(None);
            }
        }
        match self.meta_receiver.recv().await {
            Ok(segments) => Ok(Some(DataBlock::empty_with_meta(LazySegmentMeta::create(
                segments,
            )))),
            Err(_) => {
                // The channel is closed, we should return None to stop generating
                Ok(None)
            }
        }
    }
}
